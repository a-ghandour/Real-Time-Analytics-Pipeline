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
from enum import Enum

class Status(Enum):
    SUCCESS = 1
    CLIENT_ERROR = 2
    RETRY = 3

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
global_rng = random.Random(40)  # Global random generator for reproducibility
for idx, ip in enumerate(ips):
    user = {"seed": 42 + idx, "headers": dict(headers)}
    user["headers"]["X-Forwarded-For"] = ip
    user["headers"]["User-Agent"] = global_rng.choices(user_agents, k=1)[0]
    users.append(user)

tasks = global_rng.sample(users, k=dwell_config["NUM_VUSERS"]) #used sample instead of choices to avoid duplicates in the list of active users
async def main(tasks):
    async with aiohttp.ClientSession(
        timeout= aiohttp.ClientTimeout(total= dwell_config["REQUEST_TIMEOUT"])) as session:
        await asyncio.gather(*(user_loop(session, user) for user in tasks))


async def user_loop(client, user):
    rng = random.Random(user["seed"])                
    while True:                                       
        host = rng.choices(host_names, weights=host_weights, k=1)[0]
        host_config = host_profiles[host]
        user["headers"]["Host"] = host
        hits = await user_session(host, host_config, client, user, rng)
        if hits == 0:
            continue
        await asyncio.sleep(rng.uniform(dwell_config["SESSION_GAP_MIN"], dwell_config["SESSION_GAP_MAX"]))
        
async def user_session(host, host_config, client, user, rng):
    hits = 0
    page = ""
    page_path = ""
    while True:
        if hits == 0:
            ref = rng.choices(referers, k=1)[0]
            entry_dict = host_config["ENTRY"]
            page = rng.choices(list(entry_dict.keys()), weights=list(entry_dict.values()), k=1)[0]
        else :                   
            ref = f"https://{host}{page_path}"
            page_transitions = host_config["TRANSITIONS"][page]
            page = rng.choices(list(page_transitions.keys()), weights=list(page_transitions.values()), k=1)[0]
            
        if page == "exit":
            return hits
        page_path = host_config["ROUTES"][page]["path"]
        user["headers"]["Referer"] = ref
        package = await visit(client, user["headers"], page_path)
        
        if package is Status.RETRY:
            for i in range(3):
                if package is Status.SUCCESS:
                    break
                package = await visit(client, user["headers"], page_path)
                if i == 2 and package is Status.RETRY:
                    return hits
        elif package is Status.CLIENT_ERROR:
            return hits
        
        hits += 1
        page_class = classes[host_config["ROUTES"][page]["class"]]
        median = page_class["base_median"] * host_config["speed_multiplier"]
        mu = math.log(median)
        sigma = page_class["sigma"]
        dwell_time = rng.lognormvariate(mu, sigma)
        sleep_time = max(page_class["min"] * host_config["speed_multiplier"], \
                        min(page_class["max"] * host_config["speed_multiplier"], dwell_time))
        sleep_time = min(sleep_time, host_config["hard_cap"])
        await asyncio.sleep(sleep_time)

        
async def visit(client, user, page_path):
    try:
        async with client.get(f"{BASE_URL}{page_path}", headers=user) as response:
            if response.status < 400:
                await response.read()
                return Status.SUCCESS
            elif response.status >= 500:
                return Status.RETRY
            else:
                return Status.CLIENT_ERROR 
    except asyncio.TimeoutError:
        return Status.RETRY
        # print(f"Timed out: {BASE_URL}{page_path}")  
    except aiohttp.ClientError as exc:
        return Status.RETRY
        # print(f"Request failed for {BASE_URL}{page_path}: {exc}")

asyncio.run(main(tasks))
