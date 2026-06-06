import requests
from bs4 import BeautifulSoup
from lxml import etree
import pandas as pd
import re
import boto3
from io import BytesIO
from dotenv import load_dotenv
import os

import urllib3
from logging_config import get_logger
import random
from time import strftime
import datetime
from validation import Validation
from pyspark_transformation import Transform
import json

logger = get_logger(__name__)

load_dotenv(dotenv_path=".env")

user=os.getenv("proxy_user")
password=os.getenv("proxy_password")

proxies_list = [
    f"http://{user}:{password}@38.154.203.95:5863",
    f"http://{user}:{password}@198.105.121.200:6462",
    f"http://{user}:{password}@64.137.96.74:6641",
    f"http://{user}:{password}@209.127.138.10:5784",
    f"http://{user}:{password}@38.154.185.97:6370",
    f"http://{user}:{password}@84.247.60.125:6095",
    f"http://{user}:{password}@142.111.67.146:5611",
    f"http://{user}:{password}@191.96.254.138:6185",
    f"http://{user}:{password}@104.239.107.47:5699",
    f"http://{user}:{password}@31.58.9.4:6077",
]

proxi = random.choice(proxies_list)

class DataPipeline():
    def __init__(self):
        self.data1 = []
        # self.proxy = {
        #                 "https": proxies_list
        #                 }
        self.proxies_list = proxies_list
        logs = re.search('\@([^\:]+)',proxi)
        logger.info("Datapipeline initialized")
        logger.info(f"We are using this IP {logs.group(1)}")

    def first_page(self):
        url = 'https://www.flipkart.com/search?q=earphones&otracker=search&otracker1=search&marketplace=FLIPKART&as-show=on&as=off'


        cookies = {
        'T': 'TI173190068666200217119102051018909318256420433132868928515839303084',
        'rt': 'null',
        'K-ACTION': 'null',
        'vw': '1366',
        'dpr': '1',
        'ud': '7.ob55YpFv-Bf3TXHcfJwTmBPiRuVe7uR_JgXVvbK6i1-OzGF3cBoqFw6gZKHHyEszx4KUcDuzzaUBtdBDCVvN02ma1dTzfbMohlWVbDzkAyBnslpDMBpFa2UuO8GkxrBC9HUvzVP2mdzwck3rvLDViA',
        '_gcl_au': '1.1.1197920383.1773721038',
        'vh': '633',
        'at': 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6ImQ2Yjk5NDViLWZmYTEtNGQ5ZC1iZDQyLTFkN2RmZTU4ZGNmYSJ9.eyJleHAiOjE3ODAzNjU0MjksImlhdCI6MTc3ODYzNzQyOSwiaXNzIjoia2V2bGFyIiwianRpIjoiYTIzOTQ3OWEtNzMyOC00OTI0LWFjM2EtOWI4NTc4NmM4YTlkIiwidHlwZSI6IkFUIiwiZElkIjoiVEkxNzMxOTAwNjg2NjYyMDAyMTcxMTkxMDIwNTEwMTg5MDkzMTgyNTY0MjA0MzMxMzI4Njg5Mjg1MTU4MzkzMDMwODQiLCJrZXZJZCI6IlZJOUE4MENDQjdGRjI2NDZFNzgwOEVFRTM1MjQ4QTM0MzAiLCJ0SWQiOiJtYXBpIiwidnMiOiJMTyIsInoiOiJIWUQiLCJtIjp0cnVlLCJnZW4iOjR9.24ZSjmNo0PY-a8ExbDE1waizMecMBs2uo5ShmSrJ_OU',
        }

        headers = {
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
            'Accept-Language': 'en-US,en;q=0.9',
            'Cache-Control': 'max-age=0',
            'Connection': 'keep-alive',
            'DNT': '1',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'none',
            'Sec-Fetch-User': '?1',
            'Upgrade-Insecure-Requests': '1',
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36',
            'sec-ch-ua': '"Chromium";v="148", "Google Chrome";v="148", "Not/A)Brand";v="99"',
            'sec-ch-ua-arch': '"x86"',
            'sec-ch-ua-full-version': '"148.0.7778.97"',
            'sec-ch-ua-full-version-list': '"Chromium";v="148.0.7778.97", "Google Chrome";v="148.0.7778.97", "Not/A)Brand";v="99.0.0.0"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-model': '""',
            'sec-ch-ua-platform': '"Windows"',
            'sec-ch-ua-platform-version': '"19.0.0"',
        }
        max_retry = 10

        for retry in range(max_retry):

            proxy_ip = random.choice(self.proxies_list)

            proxy = {
                "https": proxy_ip
            }

            try:
                response = requests.get(url, cookies=cookies, headers=headers, proxies=proxy, timeout=10)

                logger.info(f"Number of times: {retry}, Working proxy: {proxy_ip}")
                self.working_proxy = proxy
                break

                # if response.status_code == 200:
                #     logger.info(f"This proxy working fine {proxy}")
                #     self.working_proxy = proxy
                #     break

            except Exception as e:
                logger.error(f"Proxy failed: {proxy_ip} | {e}")
                continue

        # else:
        #     raise Exception("All proxies failed")
        # while True:
        #     proxy = random.choice(self.proxy)
        #     try:
        #         response = requests.get(url, cookies=cookies, headers=headers, proxies=proxy)
        #         logger.info(f"This proxy {proxy} worked properly")
        #         break
        #     except(
        #         requests.exceptions.ProxyError,
        #         urllib3.exceptions.MaxRetryError,
        #         requests.exceptions.ConnectTimeout,
        #         requests.exceptions.ReadTimeout
        #     ) as e:
        #         logger.info("This is bad proxy", proxy)
        #         continue

        logger.info("First Page hitting for get data")
        logger.info(f"First Page response {response.status_code}")

        soup = BeautifulSoup(response.content, 'html.parser')
        dom = etree.HTML(str(soup))

        pages = dom.xpath('//span[@class="_Omnvo"]/text()')
        text = " ".join(pages)

        page = re.search('of\s([^\s]+)',text)
        # pg = round(int(page.group(1).replace(',', '')) / 40)
        pg = 25
        self.pg = pg
        # print(pg)

        data_chunk = dom.xpath('//div[@class="RGLWAk"]')


        for data in data_chunk:
            product = data.xpath('.//a[@class="pIpigb"]/text()')
            price = data.xpath('.//div[@class="hZ3P6w"]/text()')
            strike_price = data.xpath('.//div[@class="kRYCnD"]/text()[2]')
            review = data.xpath('.//span[@class="PvbNMB"]/text()')
            rating = data.xpath('.//div[@class="MKiFS6"]/text()')
            page1 = 1
            timestamp = datetime.datetime.now().strftime("%Y-%m-%d")

            self.data1.append({
                "product": product[0] if product else None,
                "price": price[0] if price else None,
                "strike_price": strike_price[0] if strike_price else None,
                "review": review[0] if review else None,
                "rating": rating[0] if rating else None,
                "page_no": page1,
                "Timestamp": timestamp
            })


        return pg

    # first_page()

    def all_pages(self):
        pages = self.pg
        for i in range(2,pages+1):

            url = 'https://2.rome.api.flipkart.com/api/4/page/fetch'

            payload = {
                "pageUri": f"/search?q=earphones&otracker=search&otracker1=search&marketplace=FLIPKART&as-show=on&as=off&page={i}",
                
                "pageContext": {
                    "fetchSeoData": True,
                    "paginatedFetch": True,
                    "pageNumber": i
                },

                'requestContext': {
                    'type': 'BROWSE_PAGE',
                    'ssid': 'c1vexr3zls0000001778637446128',
                    'sqid': 'd3u3duq4400000001778637607072',
                },
            }
            headers = {
            'Accept': '*/*',
            'Accept-Encoding': 'gzip, deflate, br, zstd',
            'Accept-Language': 'en-US,en;q=0.9',
            'Connection': 'keep-alive',
            'Content-Type': 'application/json',
            'DNT': '1',
            'Host': '2.rome.api.flipkart.com',
            'Origin': 'https://www.flipkart.com',
            'Referer': 'https://www.flipkart.com/',
            'Sec-Fetch-Dest': 'empty',
            'Sec-Fetch-Mode': 'cors',
            'Sec-Fetch-Site': 'same-site',
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
            'X-User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36 FKUA/website/42/website/Desktop',
            'sec-ch-ua': '"Not:A-Brand";v="99", "Google Chrome";v="145", "Chromium";v="145"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"'
            }

            cookies = {
                'T': 'TI173190068666200217119102051018909318256420433132868928515839303084',
                'rt': 'null',
                'K-ACTION': 'null',
                'vw': '1366',
                'dpr': '1',
                'ud': '7.ob55YpFv-Bf3TXHcfJwTmBPiRuVe7uR_JgXVvbK6i1-OzGF3cBoqFw6gZKHHyEszx4KUcDuzzaUBtdBDCVvN02ma1dTzfbMohlWVbDzkAyBnslpDMBpFa2UuO8GkxrBC9HUvzVP2mdzwck3rvLDViA',
                '_gcl_au': '1.1.1197920383.1773721038',
                'vh': '633',
                'at': 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6ImQ2Yjk5NDViLWZmYTEtNGQ5ZC1iZDQyLTFkN2RmZTU4ZGNmYSJ9.eyJleHAiOjE3ODAzNjU0MjksImlhdCI6MTc3ODYzNzQyOSwiaXNzIjoia2V2bGFyIiwianRpIjoiYTIzOTQ3OWEtNzMyOC00OTI0LWFjM2EtOWI4NTc4NmM4YTlkIiwidHlwZSI6IkFUIiwiZElkIjoiVEkxNzMxOTAwNjg2NjYyMDAyMTcxMTkxMDIwNTEwMTg5MDkzMTgyNTY0MjA0MzMxMzI4Njg5Mjg1MTU4MzkzMDMwODQiLCJrZXZJZCI6IlZJOUE4MENDQjdGRjI2NDZFNzgwOEVFRTM1MjQ4QTM0MzAiLCJ0SWQiOiJtYXBpIiwidnMiOiJMTyIsInoiOiJIWUQiLCJtIjp0cnVlLCJnZW4iOjR9.24ZSjmNo0PY-a8ExbDE1waizMecMBs2uo5ShmSrJ_OU',
            }

            response = requests.post(url=url, headers=headers, cookies=cookies, json=payload, proxies=self.working_proxy)
            logger.info(f"Hits on page {i} and response of it {response.status_code}")

            with open(f"response_{i}.txt", "w", encoding="utf-8") as f:
                f.write(response.text)


            if response.status_code != 200:
                logger.error(f"Bad response: {response.status_code}")
                return


            if response.status_code == 200:
                try:
                    data = response.json()
                except json.JSONDecodeError:
                    logger.warning("Invalid JSON received. Trying manual fix...")

                    text = response.text

                    # Case 1: HTML returned instead of JSON
                    if text.strip().startswith("<"):
                        logger.error("Server returned HTML instead of JSON")
                        data = {}

                    else:
                        # Remove anti JSON prefix
                        text = re.sub(r'^\)\]\}\',?', '', text)

                        # Fix invalid escape characters
                        text = re.sub(r'\\(?!["\\/bfnrtu])', r'\\\\', text)

                        try:
                            data = json.loads(text)
                            logger.info("Manual JSON parsing successful")
                        except Exception as e:
                            logger.error(f"Manual JSON parsing failed: {e}")
                            data = {}

                # Safety check
                if not isinstance(data, dict):
                    data = {}


                slots = data.get("RESPONSE", {}).get("slots", {})

                for key in slots:
                    widget = key.get("widget", {})
                    products = widget.get("data", {}).get("products", [])

                    for j in products:
                        info = j.get("productInfo", {}).get("value", {})

                        self.data1.append({
                            "product": info.get("titles", {}).get("title", "No title"),
                            "price": info.get("pricing", {}).get("finalPrice", {}).get("value", 0),
                            "strike_price": info.get("pricing", {}).get("mrp", {}).get("value", 0),
                            "review": info.get("rating", {}).get("reviewCount", 0),
                            "rating": info.get("rating", {}).get("average", 0),
                            "page_no": i,
                            "Timestamp": datetime.datetime.now().strftime("%Y-%m-%d")
                        })
            else:
                self.data1.append({
                            "product": 'No title',
                            "price": 0,
                            "strike_price": 0,
                            "review": 0,
                            "rating": 0,
                            "page_no": 0,
                            "Timestamp": datetime.datetime.now().strftime("%Y-%m-%d")
                        })


    def AWS_SETUP(self):
        load_dotenv(dotenv_path=".env")
        s3 = boto3.client(
            's3',
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY"),
            aws_secret_access_key=os.getenv("AWS_SECRET_KEY")
        )

        bucket_name = "scrape-data-store-s3"

        expected_schema = {
            "product": str,
            "price": float,
            "rating": float,
            "page_no": int,
            "Timestamp": str
        }

        df = pd.DataFrame(self.data1)
    
        # df["price"] = df["price"].astype(str).str.replace("₹", "").str.replace(",", "")
        # df["price"] = pd.to_numeric(df["price"], errors="coerce")

        # df["strike_price"] = df["strike_price"].astype(str).str.replace("₹", "").str.replace(",", "")
        # df["strike_price"] = pd.to_numeric(df["strike_price"], errors="coerce")

        # df["rating"] = pd.to_numeric(df["rating"], errors="coerce")
        # df["review"] = df["review"].astype(str).str.replace("(", "").str.replace(")", "").str.replace(",", "")
        # df["review"] = pd.to_numeric(df["review"], errors="coerce")

        validator = Validation(df)
        validator.check_columns(expected_schema)
        validator.unexpected_values()

        buffer = BytesIO()

        # Store as parquet in memory
        df.to_parquet(buffer, index=False)
        logger.info(f"Data configure into a dataframe and store in buffer")

        # VERY IMPORTANT
        buffer.seek(0)

        now = datetime.datetime.now()

        year = now.strftime("%Y")
        month = now.strftime("%m")
        day = now.strftime("%d")
        time_part = now.strftime("%H%M%S")

        key = f"raw_data/year={year}/month={month}/day={day}/data_{time_part}.parquet"

        logger.info(f"Uploading to partition path: {key}")

        # Upload to S3
        s3.upload_fileobj(
            buffer,
            bucket_name,
            key
            # "raw_data_test/data.parquet"
        )
        # print(key)
        # print("Upload successful")
        logger.info("Data uploaded successful on S3.")

        pipeline = Transform()
        pipeline.run()

    # AWS_SETUP()

obj = DataPipeline()

obj.first_page()
obj.all_pages()
obj.AWS_SETUP()