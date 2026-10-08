from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from airflow.models import Variable


def current_time_pl():
    return datetime.now(ZoneInfo("Europe/Warsaw")).strftime("%H:%M:%S")


def send_telegram(text):
    telegram_id = Variable.get("telegram_id")
    api_token = Variable.get("telegram_api_token")

    url = f"https://api.telegram.org/bot{api_token}/sendMessage"
    data = {"chat_id": telegram_id, "text": text}
    response = requests.post(url, data, timeout=10)
    response.raise_for_status()


def notify_success(context):
    data_uruchomienia = context["ds"]
    liczba_ofert = context["ti"].xcom_pull(task_ids="extract_data", key="offer_count")
    success = f"Dane mieszkań z dnia {data_uruchomienia} zostały załadowane o godzinie {current_time_pl()}. Liczba ofert: {liczba_ofert}"
    send_telegram(success)


def notify_failure(context):
    reason = context.get("reason")
    data_uruchomienia = context["ds"]
    failed = f"Dane mieszkań z dnia {data_uruchomienia} nie zostały załadowane o godzinie {current_time_pl()}. Powód: {reason}"
    send_telegram(failed)
