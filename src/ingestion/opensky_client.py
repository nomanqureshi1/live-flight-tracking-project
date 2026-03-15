
import requests
import time



def pull_state(config):
    url=config["source"]["api_url"]
    retry_limit= 3 

    for attempt in range (retry_limit):
        try:
            response= requests.get(url, timeout=10)
            response.raise_for_status()
            data=response.json()
            return data["states"]
        except requests.exceptions.RequestException as e:
            print(f"Attempt {attempt+1} failed: {e}")
            time.sleep(config["source"]["rate_limit_seconds"])
            
            
        
