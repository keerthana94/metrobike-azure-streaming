import requests
URL =  "https://gbfs.citibikenyc.com/gbfs/en/station_status.json"
response = requests.get(URL)
response.raise_for_status()
data = response.json()
stations = data['data']['stations']
print(f"Total Stations: {len(stations)}")
print("\nFirst Station:\n")
print(stations[0])