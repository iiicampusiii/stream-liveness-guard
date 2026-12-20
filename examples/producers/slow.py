import sys
import time

for i in range(40):
    sys.stdout.write(f"data: chunk {i}\n\n")
    sys.stdout.flush()
    time.sleep(0.3)