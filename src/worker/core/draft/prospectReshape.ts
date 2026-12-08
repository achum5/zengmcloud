import { g } from "../../util/index.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";
import { realisticProspect } from "./realisticProspects.ts";
import { specializeProspect } from "./specializeProspects.ts";

// The league's reshaping of generated prospects' skills (Realistic or
// Specialized Draft Prospects), or undefined with both off. Realistic wins
// when both are on: each reshapes a player from stock, and doing both would
// stack them.
//
// A pro draft class is reshaped at the end of genPlayersWithoutSaving. With
// a college level, most of a class comes from college instead, made as high
// school seniors (collegeLevel/setup.ts genFreshman), so they are reshaped
// right there, as they're made - never at the draft, where a player everyone
// has watched for years would change shape the day he declares.
//
// Realistic uses the draft's own tables on them. In played leagues with
// college on (test/college/realisticDraftClassesProbe.test.ts, 2026-12-08),
// once every class came from recruits (seasons 7-10), 3-point and mid-range
// shooting paired 0.42 at the draft (0.41 without college, 0.87 with the
// setting off), dribbling and passing 0.54 (0.53, 0.84), height and 3-point
// shooting -0.46 (-0.44, -0.42), and classes were as good (ovr +0.9, +0.6
// without college). Tables fitted to freshmen through a college model came
// out uneven in play (height and 3-point shooting -0.36, dribbling and
// passing 0.68), so there are none.
//
// The caller must recalculate ovr/pot/pos/skills afterwards
// (player.develop(p, 0)).
export const getProspectReshape = ():
	| ((p: PlayerWithoutKey) => void)
	| undefined => {
	if (__SPORT !== "basketball") {
		return;
	}
	if (g.get("realisticDraftProspects")) {
		return realisticProspect;
	}
	if (g.get("specializedDraftProspects")) {
		return specializeProspect;
	}
};
