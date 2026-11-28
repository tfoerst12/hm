"""
Cau hinh cho dich vu giam sat Output tren Google Drive va kiem tra dang ky dich vu.
Dinh nghia danh sach 26 dich vu muc tieu gom ten folder, domain nguoi gui va tu khoa.
"""

import os
from typing import Any, Dict

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

CONFIG_DIR = os.getenv("CONFIG_DIR", os.path.join(BASE_DIR, "config"))
DATA_DIR = os.getenv("DATA_DIR", os.path.join(BASE_DIR, "data"))

# ID thu muc Root tren Google Drive de chua folder Services/
ROOT_FOLDER_ID = os.getenv("ROOT_FOLDER_ID", "1GUOeImks08VSq2Q-dL_dth8R94ZSGB96")

GOOGLE_CREDENTIALS_FILE = os.getenv(
    "GOOGLE_CREDENTIALS_FILE", os.path.join(CONFIG_DIR, "googleapi.json")
)
GOOGLE_TOKEN_FILE = os.getenv(
    "GOOGLE_TOKEN_FILE", os.path.join(CONFIG_DIR, "token.json")
)

# Thiet lap xu ly quet dich vu co dinh 5 luong (khong can dat env)
MAX_WORKERS = 5
MAX_LINES_PER_SERVICE_FILE = 1000

# Cau hinh quet sau Microsoft Graph API (giam page size de tranh ton RAM)
PAGE_SIZE = 25
MAX_PAGES_PER_FOLDER = int(os.getenv("MAX_PAGES_PER_FOLDER", "20"))  # Toi da 1000 thu moi folder de check triet de
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "15.0"))

# Danh sach folder mac dinh tu nhanh non_key dung khi API khong liet ke duoc mailFolders
MAIL_FOLDERS = [
    ("inbox", "Inbox"),
    ("junkemail", "Junk Email"),
    ("drafts", "Drafts"),
    ("sentitems", "Sent Items"),
    ("deleteditems", "Deleted Items"),
    ("archive", "Archive"),
]
SCAN_FOLDERS = [
    "messages",
    "mailFolders/junkemail/messages",
    "mailFolders/drafts/messages",
    "mailFolders/sentitems/messages",
    "mailFolders/deleteditems/messages",
    "mailFolders/archive/messages",
]

# Danh sach 26 dich vu can kiem tra va phan loai chi tiet, day du domain & tu khoa
SERVICES_DEFINITIONS: Dict[str, Dict[str, Any]] = {
    "Facebook": {
        "folder": "Facebook",
        "domains": ["facebookmail.com", "metamail.com", "facebook.com", "meta.com"],
        "keywords": [
            "fb security", "meta security", "facebook login", "confirm your facebook",
            "facebook confirmation", "facebook code", "reset your facebook",
            "someone tried to log in to your facebook", "facebook notification", "friend request",
            "mã xác nhận facebook", "mã bảo mật facebook", "chào mừng bạn đến với facebook",
        ],
    },
    "Amazon": {
        "folder": "Amazon",
        "domains": [
            "amazon.com", "amazon.co.uk", "amazon.de", "amazon.fr", "amazon.it",
            "amazon.es", "amazon.co.jp", "amazon.ca", "amazon.com.au", "amazon.in",
            "amazon.com.mx", "amazon.com.br", "amazon.sg",
        ],
        "keywords": [
            "your amazon order", "prime video", "amazon customer service", "amazon.com order",
            "amazon otp", "amazon password assistance", "amazon verification code", "shipment update",
            "amazon confirmation",
        ],
    },
    "Walmart": {
        "folder": "Walmart",
        "domains": ["walmart.com", "email.walmart.com", "help.walmart.com", "walmartplus.com", "orders.walmart.com"],
        "keywords": [
            "walmart order", "walmart+", "walmart verification code", "your walmart account", "walmart delivery",
        ],
    },
    "TikTok": {
        "folder": "TikTok",
        "domains": [
            "tiktok.com", "account.tiktok.com", "mail.tiktok.com", "e.tiktok.com",
            "e-mail.tiktok.com", "bytedance.com", "byteoversea.com",
        ],
        "keywords": [
            "tiktok verification", "tiktok security", "welcome to tiktok", "tiktok code",
            "mã xác minh tiktok", "tiktok login", "bytedance verification", "your tiktok account",
        ],
    },
    "Instagram": {
        "folder": "Instagram",
        "domains": ["instagram.com", "mail.instagram.com"],
        "keywords": [
            "ig verification", "confirm your instagram", "instagram security code", "welcome to instagram",
            "instagram code", "reset your instagram", "mã bảo mật instagram",
        ],
    },
    "PayPal": {
        "folder": "PayPal",
        "domains": [
            "paypal.com", "paypal.co.uk", "mail.paypal.com", "intl.paypal.com",
            "service.paypal.com", "e.paypal.com",
        ],
        "keywords": [
            "paypal balance", "paypal security", "receipt for your payment", "you sent a payment",
            "you received a payment", "confirm your paypal", "welcome to paypal", "paypal statement",
        ],
    },
    "Twitter": {
        "folder": "Twitter",
        "domains": ["twitter.com", "x.com", "bounce.twitter.com", "notify.twitter.com"],
        "keywords": [
            "welcome to x", "welcome to twitter", "new login to x", "twitter verification code",
            "x verification code", "password reset for twitter", "password reset for x",
        ],
    },
    "Threads": {
        "folder": "Threads",
        "domains": ["threads.net", "mail.threads.net"],
        "keywords": [
            "welcome to threads", "threads account", "threads notification", "threads security code",
        ],
    },
    "Discord": {
        "folder": "Discord",
        "domains": ["discord.com", "discordapp.com", "mail.discord.com"],
        "keywords": [
            "verify your email for discord", "discord security", "welcome to discord",
            "discord login", "discord authorization code", "reset your discord password",
        ],
    },
    "eBay": {
        "folder": "eBay",
        "domains": [
            "ebay.com", "ebay.co.uk", "ebay.de", "ebay.fr", "ebay.it",
            "ebay.ca", "ebay.com.au", "reply.ebay.com", "ebaymail.com",
        ],
        "keywords": [
            "ebay order", "ebay security", "welcome to ebay", "your ebay account",
            "ebay receipt", "ebay bid",
        ],
    },
    "Temu": {
        "folder": "Temu",
        "domains": ["temu.com", "order.temu.com", "mail.temu.com", "notification.temu.com", "e.temu.com"],
        "keywords": [
            "temu order", "welcome to temu", "temu verification code", "temu confirmation", "your temu package",
        ],
    },
    "Alibaba": {
        "folder": "Alibaba",
        "domains": [
            "alibaba.com", "aliexpress.com", "notice.aliexpress.com", "buyer.aliexpress.com",
            "service.alibaba.com", "mail.alibaba.com",
        ],
        "keywords": [
            "order on aliexpress", "welcome to aliexpress", "alibaba verification",
            "aliexpress order", "alibaba confirmation",
        ],
    },
    "Target": {
        "folder": "Target",
        "domains": ["target.com", "email.target.com", "orders.target.com"],
        "keywords": [
            "target order", "target circle", "target guest", "your target receipt", "target verification",
        ],
    },
    "Best Buy": {
        "folder": "Best Buy",
        "domains": ["bestbuy.com", "emailinfo.bestbuy.com", "bestbuyinfo.com"],
        "keywords": [
            "best buy order", "welcome to best buy", "best buy account", "best buy receipt", "best buy verification",
        ],
    },
    "Rakuten": {
        "folder": "Rakuten",
        "domains": ["rakuten.com", "member.rakuten.com", "rakuten.co.jp", "mail.rakuten.com", "email.rakuten.com"],
        "keywords": [
            "cash back at rakuten", "welcome to rakuten", "rakuten account", "rakuten verification", "rakuten confirmation",
        ],
    },
    "Steam": {
        "folder": "Steam",
        "domains": ["steampowered.com", "valvesoftware.com", "steamcommunity.com"],
        "keywords": [
            "steam guard", "steam purchase", "valve corporation", "steam account",
            "steam code", "your steam wishlist", "thank you for your steam purchase",
        ],
    },
    "Epic Games": {
        "folder": "Epic Games",
        "domains": ["epicgames.com", "mail.epicgames.com", "acct.epicgames.com", "e.epicgames.com"],
        "keywords": [
            "epic games security code", "epic games account", "welcome to epic games",
            "unreal engine account", "fortnite purchase", "epic games receipt",
        ],
    },
    "Riot Games": {
        "folder": "Riot Games",
        "domains": ["riotgames.com", "email.riotgames.com"],
        "keywords": [
            "riot id", "riot games account", "welcome to riot", "riot games code",
            "valorant account", "league of legends account",
        ],
    },
    "Proton Mail": {
        "folder": "Proton Mail",
        "domains": ["proton.me", "protonmail.com", "notify.proton.me"],
        "keywords": [
            "welcome to proton", "proton account", "verify your proton email",
            "proton recovery email", "proton verification code",
        ],
    },
    "Apple": {
        "folder": "Apple",
        "domains": ["apple.com", "email.apple.com", "id.apple.com", "appleid.apple.com"],
        "keywords": [
            "apple id", "apple account", "icloud verification", "apple verification code",
            "receipt from apple", "invoice from apple", "apple id code",
        ],
    },
    "ChatGPT": {
        "folder": "ChatGPT",
        "domains": ["openai.com", "chatgpt.com", "email.openai.com"],
        "keywords": [
            "openai verification", "welcome to openai", "chatgpt plus invoice",
            "verify your openai account", "openai login code",
        ],
    },
    "Claude": {
        "folder": "Claude",
        "domains": ["anthropic.com", "mail.anthropic.com"],
        "keywords": [
            "claude temporary code", "welcome to claude", "anthropic account",
            "claude pro", "verify your claude account",
        ],
    },
    "DeepSeek": {
        "folder": "DeepSeek",
        "domains": ["deepseek.com", "mail.deepseek.com"],
        "keywords": [
            "deepseek verification", "welcome to deepseek", "deepseek code", "deepseek api account",
        ],
    },
    "Netflix": {
        "folder": "Netflix",
        "domains": ["netflix.com", "mailer.netflix.com"],
        "keywords": [
            "welcome to netflix", "complete your netflix", "netflix membership",
            "who was watching", "netflix sign-in", "netflix payment", "reset your netflix password",
        ],
    },
    "Uber": {
        "folder": "Uber",
        "domains": ["uber.com", "email.uber.com", "ubereats.com"],
        "keywords": [
            "your uber receipt", "welcome to uber", "ubereats order", "uber verification code", "your trip receipt",
        ],
    },
    "Costco": {
        "folder": "Costco",
        "domains": ["costco.com", "members.costco.com", "member.costco.com", "order.costco.com"],
        "keywords": [
            "costco membership", "costco wholesale", "costco order confirmation", "your costco receipt",
        ],
    },
}

