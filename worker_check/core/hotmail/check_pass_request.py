import requests
import urllib.parse
import re
from bs4 import BeautifulSoup
from urllib.parse import urlencode
import os

# tạo thư mục response nếu chưa tồn tại
# if not os.path.exists("response"):
#     os.makedirs("response")

from .config import REDIRECT_URI, SCOPES, TENANT

def get_login_url(email: str, runtime_config):
    params = {
        "client_id": runtime_config.client_id,
        "response_type": "code",
        "redirect_uri": REDIRECT_URI,
        "response_mode": "query",
        "scope": " ".join(SCOPES),
        "login_hint": email,
    }
    return f"https://login.microsoftonline.com/{TENANT}/oauth2/v2.0/authorize?{urlencode(params)}"

def extract_ms_login_params(html: str):
    mkt = None
    client_id = None
    contextid = None
    opid = None
    bk = None
    uaid = None
    pid = None
    lc = None

    # Lấy mkt
    mkt_match = re.search(r"[?&]mkt=([^&\"]+)", html)
    if mkt_match:
        mkt = mkt_match.group(1)

    # Lấy từ sRawQueryString
    raw_query_match = re.search(r'"sRawQueryString":"([^"]+)"', html)
    if raw_query_match:
        raw_query = raw_query_match.group(1)
        params = dict(re.findall(r'([^=&]+)=([^&]+)', raw_query))

        client_id = params.get("client_id")
        contextid = params.get("contextid")
        opid = params.get("opid")
        bk = params.get("bk")
        uaid = params.get("uaid")

    # Fallback uaid
    if not uaid:
        uaid_match = re.search(r'"sUnauthSessionID":"([^"]+)"', html)
        if uaid_match:
            uaid = uaid_match.group(1)

    # Lấy pid
    pid_match = re.search(r'pid=([0-9]+)', html)
    if pid_match:
        pid = pid_match.group(1)

    # Lấy lc
    lc_match = re.search(r'[?&]lc=([^&"]+)', html)
    if lc_match:
        lc = lc_match.group(1)

    return mkt, client_id, contextid, opid, bk, uaid, pid, lc

def extract_ppft(html: str):
    match = re.search(r'"sFTTag":"<input[^>]+value=\\?"([^"\\]+)', html)
    if match:
        return match.group(1)
    return None

def extract_client_id(html: str):
    match = re.search(r'"sClientId":"([0-9A-F]+)"', html)
    if match:
        return match.group(1)
    return None

def request_use_password(session, client_id, contextid, opid, bk, uaid, email, mkt, lc):
    url = f"https://login.live.com/oauth20_authorize.srf?client_id={client_id}&client_id={client_id}&contextid={contextid}&opid={opid}&bk={bk}&login_hint={email}&mkt={mkt}&lc={lc}&uaid={uaid}"
    headers = {
        'accept': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
        'Connection': 'keep-alive',
    }
    try:
        response = session.get(url, headers=headers, allow_redirects=True, timeout=15)
        if response.status_code == 200:
            ppft = extract_ppft(response.text)
            sclient_id = extract_client_id(response.text)
            return ppft, sclient_id
        return None, None
    except Exception as e:
        return None, None

def request_url_login(session, url_login):
    url = url_login
    headers = {
        'accept': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
        'Connection': 'keep-alive',
    }
    try:
        response = session.get(url, headers=headers, allow_redirects=True, timeout=15)
        if response.status_code == 200:
            mkt, client_id, contextid, opid, bk, uaid, pid, lc = extract_ms_login_params(response.text)
            return mkt, client_id, contextid, opid, bk, uaid, pid, lc
        return (None, None, None, None, None, None, None, None)
    except Exception as e:
        return (None, None, None, None, None, None, None, None)
    
def request_login(session, client_id, contextid, opid, bk, uaid, pid, ppft, email, password):
    url = f"https://login.live.com/ppsecure/post.srf?mkt=EN-US&client_id={client_id}&contextid={contextid}&opid={opid}&bk={bk}&uaid={uaid}&pid={pid}"
    headers = {
        'accept': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
        'Connection': 'keep-alive',
    }
    data = {
        "ps": "2",
        "psRNGCDefaultType": "1",
        "PPSX": "Passp",
        "NewUser": "1",
        "fspost": "0",
        "i21": "0",
        "PPFT": ppft,
        "CookieDisclosure": "0",
        "IsFidoSupported": "1",
        "isSignupPost": "0",
        "isRecoveryAttemptPost": "0",
        "i13": "1",
        "login": email,
        "loginfmt": email,
        "type": "11",
        "LoginOptions": "1",
        "cpr": "0",
        "passwd": password,
    }
    try:
        response = session.post(url, headers=headers, data=data, allow_redirects=True, timeout=15)
        # with open(f"response/response_{email}.html", "w", encoding="utf-8") as f:
        #     f.write("===== STATUS CODE =====\n")
        #     f.write(str(response.status_code) + "\n\n")
            
        #     f.write(response.text)
        if response.status_code == 200:
            return response.text, response.status_code
        else:
            return None, response.status_code
    except Exception as e:
        return None, None
