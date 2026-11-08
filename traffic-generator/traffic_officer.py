# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "requests>=2.34.2",
# ]
# ///
import requests
import random


BASE_URL = "http://localhost:3000"
headers = {
    "Host" : "example.com",
    "X-Forwarded-For": "127.0.0.1",
    "Referer": "https://example.com",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
}

ips = open("ips.txt", "r").read().splitlines()
hostnames = ("techcreator.io", "devblog.com", "datacatalog.com")
referrers = ()
user_agents = ()

random.seed(42)

while True:
    try:
        headers["X-Forwarded-For"] = random.choice(ips)
        headers["Host"] = random.choice(hostnames)
        headers["Referer"] = random.choice(referrers)
        headers["User-Agent"] = random.choice(user_agents)
    except Exception as e:
        print(f"Error while making request to {BASE_URL}: {e}")