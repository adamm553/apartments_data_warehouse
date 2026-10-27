from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from airflow.models import Variable


def current_time_pl():
    return datetime.now(ZoneInfo("Europe/Warsaw")).strftime("%H:%M:%S")


def send_telegram(text: str, chat_ids_variable: str = "telegram_id") -> None:
    telegram_id = Variable.get("telegram_id")
    chat_ids = Variable.get(chat_ids_variable, default_var=telegram_id)
    api_token = Variable.get("telegram_api_token")
    url = f"https://api.telegram.org/bot{api_token}/sendMessage"

    for chat_id in chat_ids.split(","):
        data = {"chat_id": chat_id.strip(), "text": text}
        response = requests.post(url, data, timeout=10)
        response.raise_for_status()


def notify_success(context):
    data_uruchomienia = context["ds"]
    today = context["ti"].xcom_pull(task_ids="sanity_check_bronze", key="today")
    avg_7d = context["ti"].xcom_pull(task_ids="sanity_check_bronze", key="avg_7d")
    avg_text = f"{avg_7d:.0f}" if avg_7d is not None else "brak historii"

    success = (
        f"✅ Dane z dnia {data_uruchomienia} załadowane i zweryfikowane {current_time_pl()}.\n"
        f"Oferty: {today} (średnia z 7 dni: {avg_text}).\n"
        "Sanity check i testy jakości: OK."
    )
    send_telegram(success)


def notify_task_failure(context):
    data_uruchomienia = context["ds"]
    task_id = context["task_instance"].task_id
    exception = context.get("exception")
    failed = f"❌ Dnia {data_uruchomienia} o godzinie {current_time_pl()} task {task_id} zakończył się błędem {exception}."
    send_telegram(failed)
