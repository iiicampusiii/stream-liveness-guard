import sys
import time

for i in range(20):
    sys.stdout.write(f"data: chunk {i}\n\n")
    sys.stdout.flush()
    time.sleep(0.02)
sys.stdout.write("[DONE]\n")
sys.stdout.flush()