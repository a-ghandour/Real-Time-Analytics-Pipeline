# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "requests>=2.34.2",
# ]
# ///
import requests
import random
import math
import numpy as np
import asyncio
import json
from dotenv import dotenv_values

env_vars = dotenv_values(".env") 
with open("config.json", "r") as f:
    config = json.load(f)

BASE_URL = env_vars["BASE_URL"]

headers = {
    "Host" : "example.com",
    "X-Forwarded-For": "127.0.0.1",
    "Referer": "https://example.com",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}

ips = config.get("IPS", [])
host_names = list(config.get("HOSTS", {}).keys())
host_weights = list(config.get("HOSTS", {}).values())
referers = config.get("REFERERS", [])
user_agents = config.get("USER_AGENTS", [])
host_profiles = config.get("HOST_PROFILES", {})
dwell_config = config.get("DWELL", {})
classes = dwell_config.get("CLASSES", {})
users = list()
for idx, ip in enumerate(ips):
    user = headers.copy()
    user["X-Forwarded-For"] = ip
    user["User-Agent"] = random.choice(user_agents)
    user["seed"] = 42 + idx
    users.append(user)


async def user_loop(client, user):
    rng = random.Random(user["seed"])                 
    while True:                                       
        host = rng.choices(host_names, weights=host_weights, k=1)[0]
        host_config = host_profiles[host]
        entry_dict = host_profiles[host]["ENTRY"]
        page = rng.choices(list(entry_dict.keys()), weights=list(entry_dict.values()), k=1)[0]
        ref = rng.choice(referers, k=1)[0]
        await visit(client, user, host, page, ref)
        while True:                          
            page_class = classes[host_config["ROUTES"][page]["class"]]
            median = page_class["base_median"] * host_config["speed_multiplier"]
            mu = math.log(median)
            sigma = page_class["sigma"]
            dwell_time = rng.lognormvariate(mu, sigma)
            sleep_time = max(page_class["min"] * host_config["speed_multiplier"], \
                         min(page_class["max"] * host_config["speed_multiplier"], dwell_time))
            sleep_time = min(sleep_time, host_config["hard_cap"])
            await asyncio.sleep(sleep_time)
            # nxt = pick_next(rng, TRANSITIONS[host][page])    
            page_transitions = host_config["TRANSITIONS"][page]
            nxt = rng.choices(list(page_transitions.keys()), weights=list(page_transitions.values()), k=1)[0]
            if nxt == "exit":
                break                                   # leave silently — no event
            page_path = host_config["ROUTES"][page]["path"]
            ref, page = f"https://{host}{page_path}", nxt
            await visit(client, user, host, page, ref)
        await asyncio.sleep(rng.uniform(*EXIT_GAP))