# put.py NET.pt : what was taught into the game's files (learned/guardStep.ts, helpStep.ts, takesIn.ts)
import torch, sys, re
from steps import LEARNED as L

s = torch.load(sys.argv[1])


def num(x):
    r = ("%.4f" % x).rstrip("0").rstrip(".")
    return "0" if r in ("-0", "") else r


def lit(name, N):
    return (
        f"const {name}: StepNet = {{\n"
        + "".join(
            f"\t{k}: [\n"
            + "".join("\t\t[" + ", ".join(num(float(x)) for x in r) + "],\n" for r in N[k])
            + "\t],\n"
            for k in ("on", "sees", "does")
        )
        + "};\n"
    )


for f, nm, k in (("guardStep.ts", "GUARD", "G"), ("helpStep.ts", "HELP", "H")):
    t = open(L + f).read()
    i = t.index(f"const {nm}: StepNet = {{")
    j = t.index("\n};\n", i) + 4
    open(L + f, "w").write(t[:i] + lit(nm, s[k]) + t[j:])
T = s["T"]
t = open(L + "takesIn.ts").read()
w = ("his", "shoots", "passer", "rest")
for nm, v in (("TAKES", T["mid"]), ("TAKES_OVER", T["over"])):
    t = re.sub(
        r"export const %s = \{[^}]*\};" % nm,
        "export const %s = { " % nm
        + ", ".join(f"{a}: {num(round(float(b),2))}" for a, b in zip(w, v))
        + " };",
        t,
    )
open(L + "takesIn.ts", "w").write(t)
print(re.findall(r"export const TAKES\w* = .*", t)[:2])
