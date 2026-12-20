import sys
import time

sys.stdout.write("data: start\n\n")
sys.stdout.flush()
time.sleep(0.2)
while True:
    sys.stdout.write(": keepalive\n\n")
    sys.stdout.flush()
    time.sleep(0.2)