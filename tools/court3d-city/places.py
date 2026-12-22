# EVERY CITY OF THE GAME'S: its key, its name on the map (cityLocations.ts, or
# the region's own), where its skyline stands and how far round it the map is
# fetched (km each way).
#   python places.py [key ...]   fetches what is not here yet (fetch.py, far.py)
import math, os, subprocess, sys
from concurrent.futures import ThreadPoolExecutor

PLACES = {
    "sf": ("San Francisco", 37.7935, -122.4010, 9), "nyc": ("New York", 40.7130, -74.0060, 13), "den": ("Denver", 39.7450, -104.9930, 8),
    "atl": ("Atlanta", 33.7600, -84.3870, 7), "bos": ("Boston", 42.3560, -71.0620, 7), "bkn": ("Brooklyn", 40.6950, -73.9850, 8),
    "cha": ("Charlotte", 35.2270, -80.8430, 6), "chi": ("Chicago", 41.8830, -87.6280, 8), "cle": ("Cleveland", 41.4990, -81.6940, 6),
    "dal": ("Dallas", 32.7810, -96.7980, 7), "det": ("Detroit", 42.3310, -83.0460, 7), "hou": ("Houston", 29.7590, -95.3680, 7),
    "ind": ("Indianapolis", 39.7685, -86.1580, 6), "la": ("Los Angeles", 34.0500, -118.2530, 8), "mem": ("Memphis", 35.1470, -90.0530, 6),
    "mia": ("Miami", 25.7750, -80.1900, 8), "mil": ("Milwaukee", 43.0390, -87.9060, 6), "min": ("Minneapolis", 44.9770, -93.2690, 6),
    "nola": ("New Orleans", 29.9510, -90.0720, 6), "okc": ("Oklahoma City", 35.4690, -97.5170, 6), "orl": ("Orlando", 28.5410, -81.3790, 6),
    "phi": ("Philadelphia", 39.9520, -75.1650, 7), "phx": ("Phoenix", 33.4490, -112.0740, 7), "pdx": ("Portland", 45.5180, -122.6740, 6),
    "sac": ("Sacramento", 38.5790, -121.4970, 6), "sat": ("San Antonio", 29.4240, -98.4900, 6), "slc": ("Salt Lake City", 40.7650, -111.8910, 6),
    "tor": ("Toronto", 43.6450, -79.3830, 7), "was": ("Washington", 38.8890, -77.0300, 7),
    "abq": ("Albuquerque", 35.0850, -106.6500, 6), "anc": ("Anchorage", 61.2170, -149.8900, 6), "aus": ("Austin", 30.2660, -97.7440, 6),
    "bal": ("Baltimore", 39.2850, -76.6110, 6), "boi": ("Boise", 43.6150, -116.2020, 6), "buf": ("Buffalo", 42.8840, -78.8760, 6),
    "cgy": ("Calgary", 51.0470, -114.0680, 6), "cin": ("Cincinnati", 39.1000, -84.5120, 6), "cbus": ("Columbus", 39.9630, -83.0000, 6),
    "edm": ("Edmonton", 53.5430, -113.4930, 6), "hnl": ("Honolulu", 21.2850, -157.8380, 8), "jax": ("Jacksonville", 30.3260, -81.6590, 6),
    "kc": ("Kansas City", 39.0990, -94.5830, 6), "lv": ("Las Vegas", 36.1140, -115.1720, 7), "lou": ("Louisville", 38.2570, -85.7580, 6),
    "mtl": ("Montreal", 45.5020, -73.5670, 7), "nash": ("Nashville", 36.1620, -86.7780, 6), "nwk": ("Newark", 40.7360, -74.1720, 7),
    "oak": ("Oakland", 37.8040, -122.2710, 7), "oma": ("Omaha", 41.2590, -95.9330, 6), "ott": ("Ottawa", 45.4230, -75.6990, 6),
    "pit": ("Pittsburgh", 40.4410, -80.0030, 6), "prov": ("Providence", 41.8240, -71.4120, 6), "que": ("Quebec", 46.8130, -71.2060, 6),
    "ral": ("Raleigh", 35.7790, -78.6390, 6), "sd": ("San Diego", 32.7150, -117.1640, 8), "sj": ("San Jose", 37.3340, -121.8890, 6),
    "sea": ("Seattle", 47.6090, -122.3390, 8), "stl": ("St. Louis", 38.6260, -90.1880, 6), "tam": ("Tampa", 27.9470, -82.4580, 6),
    "van": ("Vancouver", 49.2850, -123.1180, 7), "vb": ("Virginia Beach", 36.8510, -75.9780, 6), "wpg": ("Winnipeg", 49.8930, -97.1360, 6),
    "ams": ("Amsterdam", 52.3760, 4.9000, 6), "ath": ("Athens", 37.9720, 23.7300, 6), "bei": ("Beijing", 39.9150, 116.4300, 9),
    "beg": ("Belgrade", 44.8150, 20.4500, 6), "ber": ("Berlin", 52.5180, 13.4000, 6), "bog": ("Bogota", 4.6080, -74.0720, 6),
    "bru": ("Brussels", 50.8500, 4.3550, 6), "bue": ("Buenos Aires", -34.6060, -58.3720, 7), "cai": ("Cairo", 30.0125, 31.1790, 8),
    "cph": ("Copenhagen", 55.6790, 12.5850, 6), "dlh": ("Delhi", 28.6140, 77.2200, 7), "ist": ("Istanbul", 41.0170, 28.9760, 7),
    "jkt": ("Jakarta", -6.1900, 106.8230, 8), "joh": ("Johannesburg", -26.2000, 28.0430, 6), "kau": ("Kaunas", 54.8960, 23.9000, 5),
    "kyi": ("Kyiv", 50.4470, 30.5400, 7), "lag": ("Lagos", 6.4490, 3.4100, 8), "lim": ("Lima", -12.1000, -77.0300, 8),
    "lis": ("Lisbon", 38.7080, -9.1400, 7), "lon": ("London", 51.5080, -0.0900, 7), "mad": ("Madrid", 40.4200, -3.7050, 8),
    "mnl": ("Manila", 14.5700, 121.0000, 8), "mcm": ("McMurdo Station", -77.8460, 166.6760, 6), "mel": ("Melbourne", -37.8170, 144.9640, 6),
    "mex": ("Mexico City", 19.4290, -99.1550, 8), "mos": ("Moscow", 55.7520, 37.6000, 8), "par": ("Paris", 48.8610, 2.3100, 7),
    "rio": ("Rio de Janeiro", -22.9510, -43.1850, 8), "riy": ("Riyadh", 24.7000, 46.6800, 8), "rom": ("Rome", 41.8960, 12.4830, 6),
    "san": ("Santiago", -33.4200, -70.6100, 7), "seo": ("Seoul", 37.5450, 126.9900, 9), "sin": ("Singapore", 1.2850, 103.8550, 7),
    "sto": ("Stockholm", 59.3240, 18.0700, 6), "syd": ("Sydney", -33.8590, 151.2110, 7), "tpe": ("Taipei", 25.0360, 121.5500, 7),
    "teh": ("Tehran", 35.7300, 51.4000, 9), "tlv": ("Tel Aviv", 32.0750, 34.7800, 6), "tyo": ("Tokyo", 35.6700, 139.7500, 9),
    "war": ("Warsaw", 52.2320, 21.0060, 6),
}


def fetch(key):
    _, la, lo, km = PLACES[key]
    dy = km / 111.1
    dx = dy / math.cos(math.radians(la))
    here = os.path.dirname(os.path.abspath(__file__))
    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    for cmd in (["fetch.py", key, *map(str, (lo - dx, la - dy, lo + dx, la + dy))], ["far.py", key, str(la), str(lo), "62"]):
        r = subprocess.run([sys.executable, os.path.join(here, cmd[0]), *cmd[1:]], env=env, capture_output=True, text=True)
        print(r.stdout.replace("\n", " | "), r.stderr[-300:], flush=True)


if __name__ == "__main__":
    with ThreadPoolExecutor(3) as ex:
        list(ex.map(fetch, sys.argv[1:] or PLACES))
