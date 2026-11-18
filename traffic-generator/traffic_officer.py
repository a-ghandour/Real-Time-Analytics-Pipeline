# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "aiohttp>=3.14.5",
#     "dotenv>=0.9.9",
# ]
# ///
import aiohttp
import random
import math
import asyncio
import json
from dotenv import dotenv_values

env_vars = dotenv_values("../.env") 
with open("../config.json", "r") as f:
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
    user = {"seed": 42 + idx, "headers": dict(headers)}
    user["headers"]["X-Forwarded-For"] = ip
    user["headers"]["User-Agent"] = random.choices(user_agents, k=1)[0]
    users.append(user)

tasks = random.choices(users, k=dwell_config["NUM_VUSERS"])
async def main(tasks):
    async with aiohttp.ClientSession(
        timeout= aiohttp.ClientTimeout(total= dwell_config["REQUEST_TIMEOUT"])) as session:
        await asyncio.gather(*(user_loop(session, user) for user in tasks))


async def user_loop(client, user):
    rng = random.Random(user["seed"])                
    while True:                                       
        host = rng.choices(host_names, weights=host_weights, k=1)[0]
        host_config = host_profiles[host]
        entry_dict = host_profiles[host]["ENTRY"]
        page = rng.choices(list(entry_dict.keys()), weights=list(entry_dict.values()), k=1)[0]
        ref = rng.choices(referers, k=1)[0]
        user["headers"]["Referer"] = ref
        user["headers"]["Host"] = host
        page_path = host_config["ROUTES"][page]["path"]
        await visit(client, user["headers"], page_path)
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
            page_transitions = host_config["TRANSITIONS"][page]
            nxt = rng.choices(list(page_transitions.keys()), weights=list(page_transitions.values()), k=1)[0]
            previous_page_path = host_config["ROUTES"][page]["path"]
            if nxt == "exit":
                break

            ref, page = f"https://{host}{previous_page_path}", nxt
            page_path = host_config["ROUTES"][page]["path"]
            user["headers"]["Referer"] = ref
            await visit(client, user["headers"], page_path)
        await asyncio.sleep(rng.uniform(dwell_config["SESSION_GAP_MIN"], dwell_config["SESSION_GAP_MAX"]))
        
        
async def visit(client, user, page_path):
    try:
        async with client.get(f"{BASE_URL}{page_path}", headers=user) as response:
            await response.read()
    except asyncio.TimeoutError:
        print(f"Timed out: {BASE_URL}{page_path}")  
    except aiohttp.ClientError as exc:
        print(f"Request failed for {BASE_URL}{page_path}: {exc}")

asyncio.run(main(tasks))
