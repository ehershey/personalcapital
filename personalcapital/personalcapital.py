import requests
import pickle
import sys
import os
import re

csrf_regexp = re.compile(r"globals.csrf='([a-f0-9-]+)'")
base_url = 'https://pc-api.empower-retirement.com'
api_endpoint = base_url + '/api'
csrf_url = base_url + '/page/login/freemiumApp'

COOKIE_CACHE_FILE= os.path.join(os.environ["HOME"], ".personalcapitalsession")

SP_HEADER_KEY = "spHeader"
SUCCESS_KEY = "success"
CSRF_KEY = "csrf"
AUTH_LEVEL_KEY = "authLevel"
ERRORS_KEY = "errors"

def getSpHeaderValue(result, valueKey):
    if (SP_HEADER_KEY in result) and (valueKey in result[SP_HEADER_KEY]):
        return result[SP_HEADER_KEY][valueKey]
    return None

def getErrorValue(result):
    try:
        return getSpHeaderValue(result, ERRORS_KEY)[0]['message']
    except (ValueError, IndexError):
        return None

class AuthLevelEnum(object):
    USER_REMEMBERED = "USER_REMEMBERED"
    SESSION_AUTHENTICATED = "SESSION_AUTHENTICATED"

class TwoFactorVerificationModeEnum(object):
    SMS = 0
    # PHONE = 1
    EMAIL = 2

class RequireTwoFactorException(Exception):
    pass

class LoginFailedException(Exception):
    pass

class AccessNotAvailableException(Exception):
    pass

class BlockedException(Exception):
    pass

class PersonalCapital(object):
    def __init__(self):
        self.__session = requests.Session()
        self.__session.headers.update({'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.2 Safari/605.1.15'})

        try:
            with open(COOKIE_CACHE_FILE, 'rb') as f:
                self.__session.cookies.update(pickle.load(f))
        except FileNotFoundError: # first run or no file
            pass
        self.__csrf = ""

    def login(self, username, password):
        #print(f"in {self}.login({username},{password})")
        print(f"sys.version: {sys.version}")
        initial_csrf = self.__get_csrf_from_home_page(base_url)
        print(f"username: {username}")
        #print(f"password: {password}")
        print(f"initial_csrf: {initial_csrf}")
        csrf, auth_level = self.__identify_user(username, initial_csrf)
        print(f"csrf: {csrf}")
        print(f"self.__csrf: {self.__csrf}")
        print(f"auth_level: {auth_level}")

        if (self.__csrf or csrf) and auth_level:
            if ((not self.__csrf ) and csrf):
                self.__csrf = csrf
            if auth_level != AuthLevelEnum.USER_REMEMBERED and auth_level != AuthLevelEnum.SESSION_AUTHENTICATED:
                raise RequireTwoFactorException()
            result = self.__authenticate_password(password).json()
            if getSpHeaderValue(result, SUCCESS_KEY) == False:
                raise LoginFailedException(getErrorValue(result))
        else:
            raise LoginFailedException()
        self.save_session()

    def save_session(self):
        #print(f"COOKIE_CACHE_FILE: {COOKIE_CACHE_FILE}")
        with open(COOKIE_CACHE_FILE, 'wb') as f:
            #print(f"dumping with a pickle to COOKIE_CACHE_FILE")
            pickle.dump(self.__session.cookies, f)
            #print(f"done")

    def authenticate_password(self, password):
        return self.__authenticate_password(password)

    def two_factor_authenticate(self, mode, code):
        if mode == TwoFactorVerificationModeEnum.SMS:
            return self.__authenticate_sms(code)
        elif mode == TwoFactorVerificationModeEnum.EMAIL:
            return self.__authenticate_email(code)

    def two_factor_challenge(self, mode):
        if mode == TwoFactorVerificationModeEnum.SMS:
            return self.__challenge_sms()
        elif mode == TwoFactorVerificationModeEnum.EMAIL:
            return self.__challenge_email()

    def fetch(self, endpoint, data = None):
        """
        for getting data after logged in
        """
        payload = {
            "lastServerChangeId": "-1",
            "csrf": self.__csrf,
            "apiClient": "WEB"
        }
        if data is not None:
            payload.update(data)

        return self.post(endpoint, payload)

    def post(self, endpoint, data):
        response = self.__session.post(api_endpoint + endpoint, data)
        return response

    def get_session(self):
        """
        return cookies as a dictionary
        """
        return requests.utils.dict_from_cookiejar(self.__session.cookies)

    def set_session(self, cookies):
        """
        sets the cookies (should be a dictionary)
        """
        self.__session.cookies = requests.utils.cookiejar_from_dict(cookies)

    def set_csrf(self, csrf):
        """
        sets the csrf to override it
        """
        self.__csrf = csrf

    def get_csrf(self):
        """
        gets the csrf
        """
        return self.__csrf


    # private methods


    def __get_csrf_from_home_page(self, url):
        r = self.__session.get(url)
        # print(f"r.text: {r.text}")
        if "not available" in r.text:
            raise AccessNotAvailableException()
        if "Enable JavaScript and cookies to continue" in r.text:
            raise BlockedException()

        found_csrf = csrf_regexp.search(r.text)

        if found_csrf:
            return found_csrf.group(1)
        return None

    def __identify_user_old(self, username, csrf):
        """
        Returns reusable CSRF code and the auth level as a 2-tuple
        """
        data = {
            "username": username,
            "csrf": csrf,
            "apiClient": "WEB",
            "bindDevice": "false",
            "skipLinkAccount": "false",
            "redirectTo": "",
            "skipFirstUse": "",
            "referrerId": "",
        }

        r = self.post("/login/identifyUser", data)

        if r.status_code == requests.codes.ok:
            result = r.json()
            new_csrf = getSpHeaderValue(result, CSRF_KEY)
            auth_level = getSpHeaderValue(result, AUTH_LEVEL_KEY)
            return (new_csrf, auth_level)

        return (None, None)

    def __identify_user(self, username, csrf):
        """
        Returns reusable CSRF code and the auth level as a 2-tuple
        """
        data = {
            "username": username,
            "csrf": csrf,
            "apiClient": "WEB",
            "bindDevice": "false",
            "skipLinkAccount": "false",
            "redirectTo": "",
            "skipFirstUse": "",
            "referrerId": "",
        }

        r = self.post("/login/querySession", data)
        print(f"r.status_code: {r.status_code}")
        return (None, AuthLevelEnum.SESSION_AUTHENTICATED)

        if r.status_code == requests.codes.ok:
            result = r.json()
            print(f"result: {result}")
            new_csrf = getSpHeaderValue(result, CSRF_KEY)
            auth_level = getSpHeaderValue(result, AUTH_LEVEL_KEY)
            return (new_csrf, auth_level)

        return (None, None)

    def __generate_challenge_payload(self, challenge_type):
        return {
            "challengeReason": "DEVICE_AUTH",
            "challengeMethod": "OP",
            "challengeType": challenge_type,
            "apiClient": "WEB",
            "bindDevice": "false",
            "csrf": self.__csrf
        }

    def __generate_authentication_payload(self, code):
        return {
            "challengeReason": "DEVICE_AUTH",
            "challengeMethod": "OP",
            "apiClient": "WEB",
            "bindDevice": "false",
            "code": code,
            "csrf": self.__csrf
        }

    def __challenge_email(self):
        data = self.__generate_challenge_payload("challengeEmail")
        return self.post("/credential/challengeEmail", data)

    def __authenticate_email(self, code):
        data = self.__generate_authentication_payload(code)
        return self.post("/credential/authenticateEmailByCode", data)

    def __challenge_sms(self):
        data = self.__generate_challenge_payload("challengeSMS")
        return self.post("/credential/challengeSms", data)

    def __authenticate_sms(self, code):
        data = self.__generate_authentication_payload(code)
        return self.post("/credential/authenticateSms", data)

    def __authenticate_password(self, passwd):
        data = {
            "bindDevice": "true",
            "deviceName": "personalcapital.py",
            "redirectTo": "",
            "skipFirstUse": "",
            "skipLinkAccount": "false",
            "referrerId": "",
            "passwd": passwd,
            "apiClient": "WEB",
            "csrf": self.__csrf
        }
        resp = self.post("/credential/authenticatePassword", data)
        print(f"resp: {resp}")
        self.save_session()
        return resp
