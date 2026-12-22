# The hair cards' pictures of locks, small, all in one file (small.bin) for a
# head seen small (see court3d/headCast.ts): each atlas's fourth size as pack.py
# made it - how lit a lock is there, how much of it is hair, a byte each.
# usage: python small.py cardsdir
# (After any new atlas: its name added here; and LOCKS_URL's v in headCast.ts.)
import sys, struct
from PIL import Image

NAMES = ['coily', 'curls', 'curly', 'knots', 'lock', 'short', 'spiky']
LEVEL = 3

root = sys.argv[1]
head = []
data = b''
for name in NAMES:
    im = Image.open(f'{root}/{name}.{LEVEL}.png').convert('RGBA')
    px = im.tobytes()
    d = bytearray(im.width * im.height * 2)
    d[0::2] = px[0::4]
    d[1::2] = px[3::4]
    head.append(struct.pack('<8sHH', name.encode(), im.width, im.height))
    data += bytes(d)
out = struct.pack('<4sI', b'LOCK', len(NAMES)) + b''.join(head) + data
open(f'{root}/small.bin', 'wb').write(out)
print('small.bin', len(out))
