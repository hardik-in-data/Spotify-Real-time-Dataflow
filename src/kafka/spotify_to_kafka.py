import json
import time
import requests
import spotipy
from kafka import KafkaProducer
from datetime import datetime, timedelta, timezone
import dateutil.parser

# === CONFIG ===
CLIENT_ID = 'YOUR_SPOTIFY_CLIENT_ID'
CLIENT_SECRET = 'YOUR_SPOTIFY_CLIENT_SECRET'
REFRESH_TOKEN = 'YOUR_SPOTIFY_REFRESH_TOKEN'
TOPIC_NAME = 'YOUR_TOPIC_NAME'
KAFKA_BROKER = 'localhost:9092'
POLL_INTERVAL = 10  # seconds
EXPIRY_WINDOW = timedelta(hours=24)
RECENT_LIMIT = 20  # number of recent tracks to fetch each poll

# === TOKEN FUNCTION ===
def get_access_token():
    res = requests.post('https://accounts.spotify.com/api/token', data={
        'grant_type': 'refresh_token',
        'refresh_token': REFRESH_TOKEN,
        'client_id': CLIENT_ID,
        'client_secret': CLIENT_SECRET
    })
    res.raise_for_status()
    return res.json()['access_token']

# === PRODUCER ===
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode()
)

# === STATE ===
seen_ids = set()
last_cleanup = datetime.now(timezone.utc)

# === STREAM FUNCTION ===
def stream():
    global seen_ids, last_cleanup

    access_token = get_access_token()
    sp = spotipy.Spotify(auth=access_token)
    now = datetime.now(timezone.utc)

    # Clear old IDs every 24 hours to allow replays
    if now - last_cleanup > EXPIRY_WINDOW:
        seen_ids.clear()
        last_cleanup = now

    new_tracks = []

    # Fetch recently played tracks
    results = sp.current_user_recently_played(limit=RECENT_LIMIT).get('items', [])

    if not results:
        print("No recently played tracks found.")
        return

    for item in results:
        track = item['track']
        played_at = dateutil.parser.isoparse(item['played_at'])

        if track['id'] in seen_ids:
            continue

        data = {
            'track_id': track['id'],
            'track_name': track['name'],
            'artist_name': track['artists'][0]['name'],
            'album_name': track['album']['name'],
            'popularity': track['popularity'],
            'explicit': track['explicit'],
            'duration_ms': track['duration_ms'],
            'track_number': track['track_number'],
            'played_at': item['played_at'],
            'fetched_at': now.isoformat()
        }

        new_tracks.append(data)
        seen_ids.add(track['id'])

    if new_tracks:
        for data in new_tracks:
            print(f"Sending: {data['track_name']} by {data['artist_name']}")
            producer.send(TOPIC_NAME, value=data)
        producer.flush()
        print(f"{len(new_tracks)} track(s) sent to Kafka.\n")
    else:
        print("No new tracks.\n")

# === MAIN LOOP ===
if __name__ == '__main__':
    print("Spotify Kafka Streamer Started...\n")
    while True:
        try:
            stream()
        except Exception as e:
            print("Error:", e)
        time.sleep(POLL_INTERVAL)
