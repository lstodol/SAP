import requests
import logging
import sys
import datetime
import json
from typing import Dict
from email.utils import parsedate_to_datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.datasource import DataSource

class SemaphoreDataApiClient:
    def __init__(
            self,
            api_key: str, 
            spark: SparkSession,
            logger: logging.Logger
        ):
        self._api_key = api_key
        self._spark = spark
        self._logger = logger.getChild("SemaphoreDataApiClient")

        self._token = None
        self._auth_headers = None
        self._token_expiry_date = None

    # TODO: handle token expiry and re-creation - use DB SDK

    def _ensure_token(self) -> str:
        # TODO:handle timestamp expiry - either by checking the token expiry date  or by checking the response
        # to get around the unknown local timezone problem, store issued date from response + local timestamp, check token age
        
    
        if self._token: #and self._token_expiry_date > datetime.datetime.now(datetime.UTC) - datetime.timedelta(minutes=1):
            return
        self._logger.info("Getting new token");
        url = 'https://sap.data.progress.cloud/token'
        payload = {"grantType": "apikey", "key": self._api_key}
        
        response = requests.post(url, data=payload)

        if response.status_code != 200:
            raise Exception(f"Error getting token: {response.status_code} - {response.text}")

        self._token_expiry_date = parsedate_to_datetime(response.json()['.expires'])
        self._token = response.json()['access_token']
        self._auth_headers = {"Authorization": f"Bearer {self._token}"}

        self._logger.info('Got access token, expiry: %s', self._token_expiry_date)

    def get_key_expiration_date(self) -> str:
        self._ensure_token()
        resp = requests.get(
            'https://sap.data.progress.cloud/api/account/apikey',
            headers=self._auth_headers
        )
        if resp.status_code != 200:
            raise Exception(f"Error getting expiration date: {resp.status_code} - {resp.text}")
        self._logger.info('Checking API key validity. Expiry date: %s', resp.json()['expiryDate'])
        expiry_date = datetime.datetime.fromisoformat(resp.json()["expiryDate"])
        return expiry_date

    def renew_api_key(self) -> str:
        self._ensure_token()
        response = requests.put(
            'https://sap.data.progress.cloud/api/account/apikey',
            headers=self._auth_headers
        )
        if response.status_code != 200:
            raise Exception(f"Error: {response.status_code} - {response.text}")
        new_api_key = response.json()['apikey']
        self._logger.info('Renewed API key, new key expiry date: %s', response.json()['expiryDate'])
        self._api_key = new_api_key
        return new_api_key

    def get_term_data(self, term_id: str) -> Dict:
        self._ensure_token()
        response = requests.get(
            f'https://sap.data.progress.cloud/semantic/prodses/SAPMarketingModel/en/terms/{term_id}.json',
            headers=self._auth_headers
        )
        if response.status_code != 200:
            raise Exception(f"Error getting term '{term_id}' data: {response.status_code} - {response.text}")
        return response.text


#TODO: refactor as DataSource subclass?
class SemaphoreEntityDictionarySource:

    def __init__(self, 
            api_client:SemaphoreDataApiClient,
            logger: logging.Logger
        ):
        
        self._api_client = api_client
        self._logger = logger.getChild(self.SemaphoreEntityDictionarySource)
  
    def getSubTermDictionary(self, term_id: str):

        self._logger.info("Getting term %s", term_id) 
        term_data = self._api_client.get_term_data(term_id)

        try:
            hierarchies = term_data["terms"][0]["term"]["hierarchy"]
            hierarchy_dict = {hierarchy["name"]: hierarchy for hierarchy in hierarchies}
            if "Narrower Term" not in hierarchy_dict:
                raise KeyError("Requested key 'Narrower Term' does not exist in hierarchy_dict")
            sub_terms = hierarchy_dict["Narrower Term"]["fields"]
            data = [(sub_term["field"]["name"], sub_term["field"]["id"]) for sub_term in sub_terms]
            self._logger.info("Got %i subterms", len(data)) 

        except KeyError as e:
            raise ValueError(f"Error parsing API response, check response schema: {e}")

        return self._spark.createDataFrame(data, ["name", "id"])

    