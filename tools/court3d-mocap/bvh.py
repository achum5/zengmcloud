# A TOOL, not part of the game: motion capture as BVH (the CMU library's,
# converted - the copy on GitHub, una-dinosauria/cmu-mocap, since the
# library's own site can't be reached from here) read without Blender, and
# every joint's place worked out frame by frame - the same JSON
# amc_to_joints.py writes, for fit.py and the court's capture.
#
#   python3 tools/court3d-mocap/bvh.py trial.bvh out.json [every]
#
# `every` keeps one frame in so many (the library's are 120 a second; 4
# keeps 30). Places are in feet, y up, as the capture had them (+z the way
# the actor faced at rest, +x his left); each frame also gives the root's
# facing (its z axis). Joints are named as the ASF names them, each place
# the far end of its bone: lfemur the knee, ltibia the ankle, lhumerus the
# elbow, and so on.
import json
import math
import sys

import numpy as np

# The library's length unit: 1/0.45 of an inch.
TO_FT = (1.0 / 0.45) / 12.0

# ASF bone (its far end) from the BVH joint whose origin is there - or,
# with "/end", that joint's end site.
NAMES = {
    "lhipjoint": "LeftUpLeg",
    "lfemur": "LeftLeg",
    "ltibia": "LeftFoot",
    "lfoot": "LeftToeBase",
    "ltoes": "LeftToeBase/end",
    "rhipjoint": "RightUpLeg",
    "rfemur": "RightLeg",
    "rtibia": "RightFoot",
    "rfoot": "RightToeBase",
    "rtoes": "RightToeBase/end",
    "lowerback": "Spine",
    "upperback": "Spine1",
    "thorax": "Neck",
    "lowerneck": "Neck1",
    "upperneck": "Head",
    "head": "Head/end",
    "lclavicle": "LeftArm",
    "lhumerus": "LeftForeArm",
    "lradius": "LeftHand",
    "lwrist": "LeftFingerBase",
    "lhand": "LeftHandIndex1",
    "lfingers": "LeftHandIndex1/end",
    "lthumb": "LThumb/end",
    "rclavicle": "RightArm",
    "rhumerus": "RightForeArm",
    "rradius": "RightHand",
    "rwrist": "RightFingerBase",
    "rhand": "RightHandIndex1",
    "rfingers": "RightHandIndex1/end",
    "rthumb": "RThumb/end",
}


def rot(axis, deg):
    a = math.radians(deg)
    c, s = math.cos(a), math.sin(a)
    if axis == "X":
        return np.array([[1, 0, 0], [0, c, -s], [0, s, c]])
    if axis == "Y":
        return np.array([[c, 0, s], [0, 1, 0], [-s, 0, c]])
    return np.array([[c, -s, 0], [s, c, 0], [0, 0, 1]])


def read(path):
    joints = []  # (name, parent index, offset, channels, end offset)
    stack = []
    tokens = open(path).read().split()
    i = 0
    motion_at = None
    while i < len(tokens):
        t = tokens[i]
        if t in ("ROOT", "JOINT"):
            joints.append(
                {"name": tokens[i + 1], "parent": stack[-1] if stack else -1, "end": None}
            )
            i += 2
        elif t == "End":
            # End Site { OFFSET x y z }
            joints[stack[-1]]["end"] = np.array([float(x) for x in tokens[i + 4 : i + 7]])
            i += 8
        elif t == "{":
            stack.append(len(joints) - 1)
            i += 1
        elif t == "}":
            stack.pop()
            i += 1
        elif t == "OFFSET":
            joints[-1]["offset"] = np.array([float(x) for x in tokens[i + 1 : i + 4]])
            i += 4
        elif t == "CHANNELS":
            n = int(tokens[i + 1])
            joints[-1]["channels"] = tokens[i + 2 : i + 2 + n]
            i += 2 + n
        elif t == "MOTION":
            motion_at = i
            break
        else:
            i += 1
    n_frames = int(tokens[motion_at + 2])
    frame_time = float(tokens[motion_at + 5])
    vals = np.array([float(x) for x in tokens[motion_at + 6 :]])
    n_ch = sum(len(j["channels"]) for j in joints)
    vals = vals.reshape(n_frames, n_ch)
    return joints, vals, frame_time


def places(joints, row):
    # Every joint's origin (and end site) in the capture's frame.
    out = {}
    world = []
    k = 0
    for j in joints:
        pos = j["offset"].copy()
        R = np.eye(3)
        for ch in j["channels"]:
            v = row[k]
            k += 1
            if ch.endswith("position"):
                pos[{"X": 0, "Y": 1, "Z": 2}[ch[0]]] = v
            else:
                R = R @ rot(ch[0], v)
        if j["parent"] < 0:
            Rw, pw = R, pos
        else:
            PR, pp = world[j["parent"]]
            pw = pp + PR @ pos
            Rw = PR @ R
        world.append((Rw, pw))
        out[j["name"]] = pw
        if j["end"] is not None:
            out[j["name"] + "/end"] = pw + Rw @ j["end"]
    return out, world[0][0]


def frame(joints, row):
    p, R0 = places(joints, row)
    j = {"root": [round(float(v) * TO_FT, 4) for v in p["Hips"]]}
    for asf, b in NAMES.items():
        j[asf] = [round(float(v) * TO_FT, 4) for v in p[b]]
    fwd = R0 @ np.array([0.0, 0.0, 1.0])
    return {"j": j, "f": [round(float(v), 4) for v in fwd]}


def main():
    src, dst = sys.argv[1], sys.argv[2]
    every = int(sys.argv[3]) if len(sys.argv) > 3 else 4
    joints, vals, ft = read(src)
    rest_row = np.zeros(vals.shape[1])
    frames = [frame(joints, vals[k]) for k in range(0, len(vals), every)]
    out = {"fps": round(1 / (ft * every), 3), "rest": frame(joints, rest_row), "frames": frames}
    with open(dst, "w") as f:
        json.dump(out, f)
    print("WROTE", dst, len(frames), "frames")


if __name__ == "__main__":
    main()
