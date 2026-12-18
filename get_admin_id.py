import os, sys
sys.path.insert(0, r'C:\Users\USER.ID-C627\Desktop\PROJETOS\cacador-de-bugs')
from telethon import TelegramClient

api_id = int(os.getenv('API_ID'))
api_hash = os.getenv('API_HASH')
session = os.getenv('TELETHON_SESSION')

client = TelegramClient(session, api_id, api_hash)
client.start()
me = client.get_me()
print(me.id)
client.disconnect()
