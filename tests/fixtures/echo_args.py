import os
import sys

print("py-args:", " ".join(sys.argv[1:]), "pid-env:", os.environ["PROCMAND_PROCESS_ID"])
