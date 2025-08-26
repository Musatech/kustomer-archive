import os
import csv
import time
import json
import asyncio

import ijson
import aiohttp
import requests
from dotenv import load_dotenv
from tqdm.asyncio import tqdm_asyncio

load_dotenv()

KUSTOMER_TOKEN = os.getenv('KUSTOMER_TOKEN')
KUSTOMER_BASE_URL = 'https://api.kustomerapp.com'

BATCH_COUNT = 0
BATCH_SIZE = 950
DELAY_BETWEEN_BATCHES_S = 60

MAX_REQUESTS_PER_MINUTE = 950
DELAY_BETWEEN_REQUESTS_S = 60 / MAX_REQUESTS_PER_MINUTE

MAX_CONCURRENT_REQUESTS = 100
REQUEST_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)


async def request_worker(session, request_data: dict):
    """
    Função assíncrona para fazer uma única requisição.
    Esta função respeita o limite de taxa.
    """

    url = request_data['url']
    method = request_data.get('method', 'GET')
    payload = request_data.get('payload')

    async with REQUEST_SEMAPHORE:
        # 1. Atraso para respeitar o limite de taxa
        await asyncio.sleep(DELAY_BETWEEN_REQUESTS_S)

        # 2. Executa a requisição HTTP
        try:
            if payload:
                async with session.request(method, url, json=payload) as response:
                    response_body = await response.json()
                    return {
                        'body': response_body,
                        'status': response.status
                    }
            else:
                async with session.request(method, url) as response:
                    response_body = await response.json()
                    return {
                        'body': response_body,
                        'status': response.status
                    }
        except aiohttp.ClientError as e:
            print(f"[{time.strftime('%H:%M:%S')}] Request to {url} failed: {e}")
            return {
                'status': 'Failed'
            }


async def make_requests_async(request_urls: list[dict]):
    """
    Orquestra a execução concorrente de todas as requisições.
    """
    responses = []

    headers = {
        'Accept': 'application/json',
        'Content-Type': 'application/json',
        'Authorization': f'Bearer {KUSTOMER_TOKEN}'
    }

    batches = [request_urls[i:i+BATCH_SIZE] for i in range(0, len(request_urls), BATCH_SIZE)]
    print(f"Iniciando {len(request_urls)} requisições em {len(batches)} lotes de até {BATCH_SIZE} requisições.")

    async with aiohttp.ClientSession(headers=headers) as session:
        for i, batch in enumerate(batches[BATCH_COUNT:], start=BATCH_COUNT):
            print(f"\n--- Iniciando Lote {i+1} de {len(batches)} ---")
            tasks = {asyncio.create_task(request_worker(session, req)) for req in batch}
            temp = []
            try:
                for task in tqdm_asyncio.as_completed(tasks, total=len(tasks)):
                    response = await task
                    responses.append(response['body'])
                    temp.append(response['body'])

                    if response.get('status') != 200:
                        print(f"\nERRO: Requisição para {response.get('url')} retornou status {response.get('status')}.")
                        print(f"Mensagem de erro: {response.get('body')}")
                        print("Cancelando todas as requisições restantes e parando o processo...")

                        for remaining_task in tasks:
                            if not remaining_task.done():
                                remaining_task.cancel()

                        await asyncio.gather(*tasks, return_exceptions=True)

                        raise RuntimeError("Processo interrompido devido a uma requisição falha.")
            except RuntimeError as e:
                raise e
                        
            with open(f'messages/messages_{i+1}.json', 'w', encoding='utf-8') as f:
                json.dump(temp, f, indent=2, ensure_ascii=False)

            if i < len(batches) - 1:
                print(f"Lote {i+1} concluído. Aguardando {DELAY_BETWEEN_BATCHES_S} segundos...")
                await asyncio.sleep(DELAY_BETWEEN_BATCHES_S)

    print("Todas as requisições foram concluídas.")
    return responses


def get_customers_metadata(payload):
    url = f'{KUSTOMER_BASE_URL}/v1/customers/search'

    headers = {
        'Accept': 'application/json',
        'Content-Type': 'application/json',
        'Authorization': f'Bearer {KUSTOMER_TOKEN}'
    }

    response = requests.request("POST", url, headers=headers, json=payload)
    results = response.json()

    return {
        'total': results['meta']['total'],
        'pages': results['meta']['totalPages'],
        'page_size': results['meta']['pageSize'],
    }


def main():
    # if not os.path.exists('customers.json'):
    #     request_urls = []
    #     for year in [2021, 2022, 2023, 2024, 2025]:
    #         payload = {
    #             "and": [
    #                 { "conversation_created_at": { "gte": f"{year}-01-01" } },
    #                 { "conversation_created_at": { "lt": f"{year+1}-01-01" } }
    #             ]
    #         }
    #         metadata = get_customers_metadata(payload)
    #         request_urls.extend([
    #             {
    #                 'url': f'{KUSTOMER_BASE_URL}/v1/customers/search?page={i+1}&pageSize=100',
    #                 'method': 'POST',
    #                 'payload': payload,
    #             }
    #             for i in range(metadata['pages'])
    #         ])
    #         print(year, metadata)
    #     
    #     start_time = time.time()
    #     customers = [customer for response in asyncio.run(make_requests_async(request_urls)) for customer in response['data']]
    #     end_time = time.time()

    #     total_duration = end_time - start_time
    #     print("\n--- Processo Concluído ---")
    #     print(f"Total de requisições: {len(request_urls)}")
    #     print(f"Tempo total de execução: {total_duration:.2f} segundos")

    #     with open('customers.json', 'w', encoding='utf-8') as f:
    #         json.dump(customers, f, indent=2, ensure_ascii=False)

    with open('customers.json') as f:
        customers = json.load(f)
    
    headers = ['customer_id', 'name', 'display_name', 'first_name', 'last_name', 'company_name', 'email', 'phone_number']
    data = [
        [
            customer['id'],
            customer['attributes'].get('name'),
            customer['attributes']['displayName'],
            customer['attributes'].get('firstName'),
            customer['attributes'].get('lastName'),
            customer['attributes'].get('companyName'),
            ','.join(entry['email'] for entry in customer['attributes']['emails']),
            ','.join(entry['phone'] for entry in customer['attributes']['phones']),
        ]
        for customer in customers
    ]

    with open('customers.csv', 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)

        writer.writerow(headers)
        writer.writerows(data)

    # conversations = []

    # request_urls = [
    #     {
    #         'url': f'{KUSTOMER_BASE_URL}/v1/customers/{customer['id']}/conversations?page=1&pageSize=1000',
    #     }
    #     for customer in customers
    # ]

    # start_time = time.time()
    # while request_urls:
    #     print(f'Processando {len(request_urls)} requisições')
    #     responses = asyncio.run(make_requests_async(request_urls))
    #     for response in responses:
    #         conversations.extend(response['data'])

    #     request_urls = [
    #         {
    #             'url': f"{KUSTOMER_BASE_URL}{response['links']['next']}",
    #         }
    #         for response in responses
    #         if response['links']['next']
    #     ]
    #     time.sleep(DELAY_BETWEEN_BATCHES_S)

    # end_time = time.time()

    # total_duration = end_time - start_time
    # print("\n--- Processo Concluído ---")
    # print(f"Total de requisições: {len(request_urls)}")
    # print(f"Tempo total de execução: {total_duration:.2f} segundos")
    
    # with open('conversations.json', 'w', encoding='utf-8') as f:
    #     json.dump(conversations, f, indent=2, ensure_ascii=False)

    # messages = []

    # with open('conversations.json') as f:
    #     conversations = ijson.items(f, 'item')

    #     request_urls = [
    #         {
    #             'url': f'{KUSTOMER_BASE_URL}/v1/conversations/{conversation['id']}/messages?page=1&pageSize=1000&include=attachments',
    #         }
    #         for conversation in conversations
    #     ]

    # start_time = time.time()
    # while request_urls:
    #     print(f'Processando {len(request_urls)} requisições')
    #     responses = asyncio.run(make_requests_async(request_urls))
    #     for response in responses:
    #         messages.extend(response['data'])

    #     request_urls = [
    #         {
    #             'url': f"{KUSTOMER_BASE_URL}{response['links']['next']}",
    #         }
    #         for response in responses
    #         if response['links']['next']
    #     ]
    #     time.sleep(DELAY_BETWEEN_BATCHES_S)

    # end_time = time.time()

    # total_duration = end_time - start_time
    # print("\n--- Processo Concluído ---")
    # print(f"Total de requisições: {len(request_urls)}")
    # print(f"Tempo total de execução: {total_duration:.2f} segundos")

if __name__ == '__main__':
    main()