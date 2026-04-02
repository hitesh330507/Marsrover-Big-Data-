import urllib.request
data = b'{"event_id":"test-1", "rover_id":"curiosity", "timestamp":"2026-03-25T12:00:00Z", "temperature":15.5, "speed":2.1, "battery_level":88.5, "tilt_x":0.0, "tilt_y":0.0}'
req = urllib.request.Request('http://localhost:8123/?query=INSERT%20INTO%20rover_telemetry%20FORMAT%20JSONEachRow', 
                             data=data)
from urllib.error import HTTPError
try:
    urllib.request.urlopen(req)
    print("Inserted successfully!")
except HTTPError as e:
    with open("out.txt", "w") as f:
        f.write(e.read().decode())
    print("Error written to out.txt")
