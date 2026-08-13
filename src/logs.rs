use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt;

use crate::{OutputStream, Result};

/// Size at which the live log file is rotated to `<name>.1`, bounding the
/// disk a long-running process can consume.
const MAX_LOG_FILE_BYTES: u64 = 10 * 1024 * 1024;

/// How many rotated files (`<name>.1` .. `<name>.N`, newest first) are kept;
/// the oldest is deleted when the chain shifts.
const MAX_ROTATED_FILES: u32 = 3;

/// Marker every persisted line carries, so a tail read back from disk can say
/// which stream printed it — the one piece of metadata the log format keeps.
const STDOUT_PREFIX: &str = "O|";
const STDERR_PREFIX: &str = "E|";

fn prefix(stream: OutputStream) -> &'static str {
    match stream {
        OutputStream::Stderr => STDERR_PREFIX,
        OutputStream::Stdout => STDOUT_PREFIX,
    }
}

/// Split a persisted line back into its stream and the text the process
/// printed. A line with no marker was written by an older procmand (or by hand)
/// and reads as stdout, so pre-existing log files still tail.
fn decode(line: &str) -> (OutputStream, String) {
    match line.split_at_checked(STDOUT_PREFIX.len()) {
        Some((STDOUT_PREFIX, rest)) => (OutputStream::Stdout, rest.to_owned()),
        Some((STDERR_PREFIX, rest)) => (OutputStream::Stderr, rest.to_owned()),
        _ => (OutputStream::Stdout, line.to_owned()),
    }
}

pub(crate) struct DiskLog {
    path: PathBuf,
    file: Option<tokio::fs::File>,
    /// Bytes in the live file, tracked so rotation does not stat every append.
    size: u64,
    max_bytes: u64,
}

impl DiskLog {
    pub fn new(path: PathBuf) -> Self {
        Self::with_max_bytes(path, MAX_LOG_FILE_BYTES)
    }

    fn with_max_bytes(path: PathBuf, max_bytes: u64) -> Self {
        Self {
            path,
            file: None,
            size: 0,
            max_bytes,
        }
    }

    /// Append one line of process output, tagged with the stream it came from
    /// (`O|` stdout, `E|` stderr). Both streams share one file so the tail
    /// keeps the order the process actually printed in; the marker is what
    /// lets a read distinguish them again.
    pub async fn append(&mut self, stream: OutputStream, line: &str) -> Result<()> {
        if self.file.is_none() {
            self.open().await?;
        }
        let prefix = prefix(stream);
        let encoded_len = (prefix.len() + line.len()) as u64 + 1;
        if self.size > 0 && self.size + encoded_len > self.max_bytes {
            self.rotate().await?;
            self.open().await?;
        }
        let file = self.file.as_mut().expect("file was just opened");
        // Flush so `tail` (which reads through a separate handle) sees the
        // line as soon as this append resolves.
        let written = async {
            file.write_all(prefix.as_bytes()).await?;
            file.write_all(line.as_bytes()).await?;
            file.write_all(b"\n").await?;
            file.flush().await
        }
        .await;
        if let Err(error) = written {
            self.file = None;
            return Err(error.into());
        }
        self.size += encoded_len;
        Ok(())
    }

    async fn open(&mut self) -> Result<()> {
        let mut options = tokio::fs::OpenOptions::new();
        options.create(true).append(true);
        // Applied on creation only: process output is owner-only even if the
        // log directory's permissions are later loosened.
        options.mode(0o600);
        let file = options.open(&self.path).await?;
        self.size = file.metadata().await?.len();
        self.file = Some(file);
        Ok(())
    }

    /// Shift the rotation chain (`.1` -> `.2`, ...) and free the live path,
    /// deleting the oldest file when the chain is full. The append handle is
    /// dropped first so the stream cannot keep writing to a renamed inode.
    async fn rotate(&mut self) -> Result<()> {
        self.file = None;
        self.size = 0;
        remove_if_exists(rotated_path(&self.path, MAX_ROTATED_FILES)).await?;
        for index in (1..MAX_ROTATED_FILES).rev() {
            rename_if_exists(
                rotated_path(&self.path, index),
                rotated_path(&self.path, index + 1),
            )
            .await?;
        }
        rename_if_exists(self.path.clone(), rotated_path(&self.path, 1)).await
    }

    /// Truncate the live file and delete the rotated chain.
    pub async fn truncate(&mut self) -> Result<()> {
        // Drop the append handle so the next append reopens the file instead
        // of writing to an inode that `create` may have replaced.
        self.file = None;
        self.size = 0;
        tokio::fs::File::create(&self.path).await?;
        for index in 1..=MAX_ROTATED_FILES {
            remove_if_exists(rotated_path(&self.path, index)).await?;
        }
        Ok(())
    }
}

fn rotated_path(path: &Path, index: u32) -> PathBuf {
    PathBuf::from(format!("{}.{index}", path.display()))
}

async fn remove_if_exists(path: PathBuf) -> Result<()> {
    match tokio::fs::remove_file(&path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn rename_if_exists(from: PathBuf, to: PathBuf) -> Result<()> {
    match tokio::fs::rename(&from, &to).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Read the last `lines` log lines through a handle of its own, so tailing
/// never blocks the append path (and with it the child's pipes).
pub(crate) async fn tail(path: PathBuf, lines: u32) -> Result<Vec<(OutputStream, String)>> {
    if lines == 0 {
        return Ok(Vec::new());
    }
    tokio::task::spawn_blocking(move || tail_file(path, lines as usize))
        .await
        .map_err(|error| std::io::Error::other(error.to_string()))?
}

/// Reads the file backwards in chunks so a tail request stays proportional to
/// the tail, not to a log file that grows without rotation.
fn tail_file(path: PathBuf, lines: usize) -> Result<Vec<(OutputStream, String)>> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut position = file.metadata()?.len();
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut newline_count = 0_usize;

    while position > 0 && newline_count <= lines {
        let read_len = position.min(8 * 1024) as usize;
        position -= read_len as u64;
        file.seek(SeekFrom::Start(position))?;
        let mut chunk = vec![0_u8; read_len];
        file.read_exact(&mut chunk)?;
        newline_count += chunk.iter().filter(|byte| **byte == b'\n').count();
        chunks.push(chunk);
    }

    // Chunks were read back to front; joining them once keeps the assembly
    // linear instead of re-copying the suffix on every iteration.
    let mut bytes = Vec::with_capacity(chunks.iter().map(Vec::len).sum());
    for chunk in chunks.iter().rev() {
        bytes.extend_from_slice(chunk);
    }

    let text = String::from_utf8_lossy(&bytes);
    let mut result: Vec<(OutputStream, String)> =
        text.lines().rev().take(lines).map(decode).collect();
    result.reverse();
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::{DiskLog, OutputStream, prefix, tail_file};

    /// Writes `count` lines straight to disk, every fifth one on stderr, and
    /// returns the pairs `tail_file` is expected to read back.
    fn write_log(count: usize) -> (std::path::PathBuf, Vec<(OutputStream, String)>) {
        let path = std::env::temp_dir().join(format!("procmand-tail-{}.log", uuid::Uuid::new_v4()));
        let mut file = std::fs::File::create(&path).unwrap();
        let mut lines = Vec::with_capacity(count);
        for index in 0..count {
            let stream = if index % 5 == 0 {
                OutputStream::Stderr
            } else {
                OutputStream::Stdout
            };
            let line = format!("line-{index} {}", "x".repeat(64));
            file.write_all(prefix(stream).as_bytes()).unwrap();
            file.write_all(line.as_bytes()).unwrap();
            file.write_all(b"\n").unwrap();
            lines.push((stream, line));
        }
        (path, lines)
    }

    #[test]
    fn tails_across_multiple_read_chunks() {
        // Enough lines that the tail spans several 8 KiB backward reads.
        let (path, lines) = write_log(500);
        let tailed = tail_file(path.clone(), 401).unwrap();
        assert_eq!(tailed, lines[500 - 401..]);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn returns_the_whole_file_when_asking_for_more_lines_than_exist() {
        let (path, lines) = write_log(7);
        let tailed = tail_file(path.clone(), 100).unwrap();
        assert_eq!(tailed, lines);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn reads_unmarked_lines_as_stdout() {
        // A log file written by an older procmand, or one a marker-less line
        // ended up in: it still tails, attributed to stdout.
        let path =
            std::env::temp_dir().join(format!("procmand-plain-{}.log", uuid::Uuid::new_v4()));
        std::fs::write(&path, "plain\nO|marked\n|bar\n").unwrap();
        assert_eq!(
            tail_file(path.clone(), 10).unwrap(),
            [
                (OutputStream::Stdout, "plain".to_owned()),
                (OutputStream::Stdout, "marked".to_owned()),
                (OutputStream::Stdout, "|bar".to_owned()),
            ]
        );
        let _ = std::fs::remove_file(path);
    }

    fn rotation_log() -> (std::path::PathBuf, DiskLog) {
        let path =
            std::env::temp_dir().join(format!("procmand-rotate-{}.log", uuid::Uuid::new_v4()));
        // Three lines of "O|line-NNNN" (12 bytes encoded) fit; a fourth rotates.
        let log = DiskLog::with_max_bytes(path.clone(), 36);
        (path, log)
    }

    fn read(path: &std::path::Path) -> String {
        std::fs::read_to_string(path).unwrap_or_default()
    }

    #[tokio::test]
    async fn rotates_the_live_file_and_drops_the_oldest() {
        let (path, mut log) = rotation_log();
        for index in 0..13 {
            log.append(OutputStream::Stdout, &format!("line-{index:04}"))
                .await
                .unwrap();
        }

        // Rotations happen before lines 3, 6, 9, and 12; the fourth rotation
        // pushes the oldest triple (0..=2) off the end of the chain.
        assert_eq!(read(&path), "O|line-0012\n");
        assert_eq!(
            read(&path.with_extension("log.1")),
            "O|line-0009\nO|line-0010\nO|line-0011\n"
        );
        assert_eq!(
            read(&path.with_extension("log.2")),
            "O|line-0006\nO|line-0007\nO|line-0008\n"
        );
        assert_eq!(
            read(&path.with_extension("log.3")),
            "O|line-0003\nO|line-0004\nO|line-0005\n"
        );
        assert!(!path.with_extension("log.4").exists());

        let _ = std::fs::remove_file(&path);
        for index in 1..=3 {
            let _ = std::fs::remove_file(path.with_extension(format!("log.{index}")));
        }
    }

    #[tokio::test]
    async fn truncate_clears_the_live_file_and_the_rotated_chain() {
        let (path, mut log) = rotation_log();
        for index in 0..6 {
            log.append(OutputStream::Stdout, &format!("line-{index:04}"))
                .await
                .unwrap();
        }
        assert!(path.with_extension("log.1").exists());

        log.truncate().await.unwrap();

        assert_eq!(read(&path), "");
        assert!(!path.with_extension("log.1").exists());
        assert!(!path.with_extension("log.2").exists());

        // Appends keep landing in the fresh live file.
        log.append(OutputStream::Stderr, "after-flush")
            .await
            .unwrap();
        assert_eq!(read(&path), "E|after-flush\n");
        let _ = std::fs::remove_file(&path);
    }
}
