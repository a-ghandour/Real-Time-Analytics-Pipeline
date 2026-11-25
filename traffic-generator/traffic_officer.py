# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "aiohttp>=3.14.5",
#     "dotenv>=0.9.9",
# ]
# ///
import time

import aiohttp
import random
import math
import asyncio
import json
from dotenv import dotenv_values
from enum import Enum
from metrics import MetricsCollector, OUTCOME_SUCCESS, OUTCOME_RETRY, OUTCOME_CLIENT_ERROR, OUTCOME_EXHAUSTED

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
dwell_classes = dwell_config.get("CLASSES", {})
users = list()
setup_rng = random.Random(40)  # Global random generator for reproducibility
for idx, ip in enumerate(ips):
    user = {"seed": 42 + idx, "headers": dict(headers)}
    user["headers"]["X-Forwarded-For"] = ip
    user["headers"]["User-Agent"] = setup_rng.choices(user_agents, k=1)[0]
    users.append(user)

active_users = setup_rng.sample(users, k=dwell_config["NUM_VUSERS"]) #used sample instead of choices to avoid duplicates in the list of active users
metrics = MetricsCollector()
async def main(active_users):
    metrics.start_reporter()          # periodic snapshots every 15s
    try:
        async with aiohttp.ClientSession(timeout= aiohttp.ClientTimeout(total= dwell_config["REQUEST_TIMEOUT"])) as client:
            await asyncio.gather(*(user_loop(client, user) for user in active_users))
    finally:
        await metrics.stop_reporter()


async def user_loop(client, user):
    rng = random.Random(user["seed"])                
    while True:                                       
        session_headers = dict(user["headers"]) #to ensure each session has its own copy of headers and avoid stale headers from previous sessions
        host = rng.choices(host_names, weights=host_weights, k=1)[0]
        host_config = host_profiles[host]
        session_headers["Host"] = host
        hits = 0
        metrics.record_session_start()
        try:
            hits = await user_session(session_headers,host, host_config, client, user, rng)
        except Exception as e:
            metrics.record_session_exception()
            print(f"Error in user session for host {host}: {e}")
        finally:
            metrics.record_session_completed(hits)
            
        if hits == 0:
            continue
        session_gap = rng.uniform(dwell_config["SESSION_GAP_MIN"], dwell_config["SESSION_GAP_MAX"])
        metrics.record_session_gap(session_gap)
        await asyncio.sleep(session_gap)
        
async def user_session(session_headers, host, host_config, client, user, rng):
    metrics.start_session_path_tracking(host, user["headers"]["X-Forwarded-For"])
    try:
        hits = 0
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
            session_headers["Referer"] = ref
            
            t_initial = time.perf_counter()
            result = await visit(client, session_headers, page_path)
            metrics.record_attempt(result, elapsed=time.perf_counter() - t_initial, host=host)
            retries = 0
            while retries < 3 and result is OUTCOME_RETRY:
                t_attempt = time.perf_counter()
                result = await visit(client, session_headers, page_path)
                
                metrics.record_attempt(result, elapsed=time.perf_counter() - t_attempt, host=host)
                retries += result is OUTCOME_RETRY
            result = OUTCOME_EXHAUSTED if (retries == 3 and result is OUTCOME_RETRY) else result
            metrics.record_logical(result, elapsed=time.perf_counter() - t_initial)
            if result is not OUTCOME_SUCCESS:
                return hits
            
            metrics.record_successful_page(page_path)
            hits += 1
            page_class = dwell_classes[host_config["ROUTES"][page]["class"]]
            median = page_class["base_median"] * host_config["speed_multiplier"]
            mu = math.log(median)
            sigma = page_class["sigma"]
            dwell_time = rng.lognormvariate(mu, sigma)
            sleep_time = max(page_class["min"] * host_config["speed_multiplier"], \
                            min(page_class["max"] * host_config["speed_multiplier"], dwell_time))
            sleep_time = min(sleep_time, host_config["hard_cap"])
            metrics.record_dwell(sleep_time)
            await asyncio.sleep(sleep_time)
    finally:
        # Ensure paths are saved to the collector even if the session errors out
        metrics.finalize_session_paths()

        
async def visit(client, headers, page_path):
    try:
        async with client.get(f"{BASE_URL}{page_path}", headers=headers) as response:
            if response.status < 400:
                await response.read()
                return OUTCOME_SUCCESS
            elif response.status >= 500:
                return OUTCOME_RETRY
            else:
                return OUTCOME_CLIENT_ERROR 
    except asyncio.TimeoutError:
        return OUTCOME_RETRY
        # print(f"Timed out: {BASE_URL}{page_path}")  
    except aiohttp.ClientError as exc:
        return OUTCOME_RETRY
        # print(f"Request failed for {BASE_URL}{page_path}: {exc}")

if __name__ == "__main__":
    try:
        asyncio.run(main(active_users))
    except KeyboardInterrupt:
        pass
    finally:
        metrics.print_final_summary()         # table on shutdown (incl. Ctrl+C)
        metrics.dump_json("traffic_metrics.json")