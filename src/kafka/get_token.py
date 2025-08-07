from spotipy.oauth2 import SpotifyOAuth

sp_oauth = SpotifyOAuth(
    client_id='YOUR_SPOTIFY_CLIENT_ID',
    client_secret='YOUR_SPOTIFY_CLIENT_SECRET',
    redirect_uri='YOUR_REDIRECT_URI',
    scope='user-read-recently-played user-read-currently-playing user-read-playback-state'
)

print("Go here and authorize:")
print(sp_oauth.get_authorize_url())

response = input("Paste redirected URL here: ")
code = sp_oauth.parse_response_code(response)
token_info = sp_oauth.get_access_token(code, as_dict=True)

print("Your refresh token:")
print(token_info['refresh_token'])


