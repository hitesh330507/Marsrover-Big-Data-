import urllib.request
import json
try:
    j = json.loads(urllib.request.urlopen('http://localhost:8081/jobs').read().decode())
    jobs = j.get('jobs', [])
    if not jobs:
        print("No jobs found")
    else:
        job_id = jobs[0]['id']
        ex_data = json.loads(urllib.request.urlopen(f'http://localhost:8081/jobs/{job_id}/exceptions').read().decode())
        ex = ex_data.get('root-exception', 'No exception found')
        with open('flink_ex.txt', 'w', encoding='utf-8') as f:
            f.write(ex)
        print("Saved to flink_ex.txt")
except Exception as e:
    print(f"Error: {e}")
