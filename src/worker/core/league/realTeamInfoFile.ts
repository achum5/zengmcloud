import * as z from "zod";
import {
	realLeagueLogosSchema,
	realLeagueNamesSchema,
	realAllStarSchema,
	realNationalSchema,
	realTrophySchema,
	splitRealTeamInfo,
} from "../../../common/realTeamLooks.ts";
import { realGearSchema } from "../../../common/realGearSchema.ts";
import { realShoesSchema } from "../../../common/realShoesSchema.ts";
import { realBallsSchema } from "../../../common/realBallSchema.ts";
import { realTrophyShapesSchema } from "../../../common/realTrophyShapes.ts";
import {
	realSchoolInfoSchema,
	realTeamInfoSchema,
} from "../../../common/types.ts";
import type { MetaAttributes } from "../../db/connectMeta.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";

// GLOBAL SETTINGS' TEAM INFO (its teams, and what it lists beside them: the
// national networks, trophy, league logos and names, shoes, gear, ball and
// the college part, School Info), checked and kept in this device's meta
// attributes, each part under its own key.

const PARTS = [
	"realTeamInfo",
	"realSchoolInfo",
	"realNational",
	"realTrophy",
	"realTrophyShapes",
	"realAllStar",
	"realLeagueLogos",
	"realLeagueNames",
	"realShoes",
	"realGear",
	"realBall",
] as const;

export type RealTeamInfoParts = {
	[Key in (typeof PARTS)[number]]?: MetaAttributes[Key];
};

// The file's parts, checked (an error naming what's wrong if one doesn't
// check out).
export const parseRealTeamInfo = (parsedJson: unknown): RealTeamInfoParts => {
	let realTeamInfo;
	let realNational;
	let realTrophy;
	let realTrophyShapes;
	let realAllStar;
	let realLeagueLogos;
	let realLeagueNames;
	let realShoes;
	let realGear;
	let realBall;
	let realSchoolInfo;

	// (Its national networks, trophy, shoes and college schools, if it
	// lists them, kept apart.)
	const {
		teams,
		national,
		trophy,
		trophyShapes,
		shoes,
		gear,
		ball,
		college,
		leagueLogos,
		leagueNames,
		allStar,
	} = splitRealTeamInfo(parsedJson);
	if (allStar !== undefined) {
		const parsed = realAllStarSchema.safeParse(allStar);
		if (!parsed.success) {
			throw new Error(
				`In real team info's allStar:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realAllStar = parsed.data;
	}
	if (leagueNames !== undefined) {
		const parsed = realLeagueNamesSchema.safeParse(leagueNames);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realLeagueNames = parsed.data;
	}
	if (leagueLogos !== undefined) {
		const parsed = realLeagueLogosSchema.safeParse(leagueLogos);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realLeagueLogos = parsed.data;
	}
	if (college !== undefined) {
		// School Info (collegeLevel/schoolInfo.ts).
		const parsed = realSchoolInfoSchema.safeParse(college);
		if (!parsed.success) {
			throw new Error(
				`In real team info's college:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realSchoolInfo = parsed.data;
	}
	if (ball !== undefined) {
		const parsed = realBallsSchema.safeParse(ball);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realBall = parsed.data;
	}
	if (gear !== undefined) {
		const parsed = realGearSchema.safeParse(gear);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realGear = parsed.data;
	}
	if (shoes !== undefined) {
		const parsed = realShoesSchema.safeParse(shoes);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realShoes = parsed.data;
	}
	if (trophyShapes !== undefined) {
		const parsed = realTrophyShapesSchema.safeParse(trophyShapes);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realTrophyShapes = parsed.data;
	}
	if (trophy !== undefined) {
		const parsed = realTrophySchema.safeParse(trophy);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realTrophy = parsed.data;
	}
	if (national !== undefined) {
		const parsed = realNationalSchema.safeParse(national);
		if (!parsed.success) {
			throw new Error(
				`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(parsed.error)}</span>`,
			);
		}
		realNational = parsed.data;
	}

	const result = realTeamInfoSchema.safeParse(teams);
	if (result.success) {
		realTeamInfo = result.data;
	} else {
		throw new Error(
			`In real team info:<br><span style="white-space: pre-wrap">${z.prettifyError(result.error)}</span>`,
		);
	}

	return {
		realTeamInfo,
		realSchoolInfo,
		realNational,
		realTrophy,
		realTrophyShapes,
		realAllStar,
		realLeagueLogos,
		realLeagueNames,
		realShoes,
		realGear,
		realBall,
	};
};

// Kept as this device's Team Info (a part it doesn't list, gone).
export const saveRealTeamInfo = async (parts: RealTeamInfoParts) => {
	const store = (await idb.meta.transaction("attributes", "readwrite")).store;
	for (const key of PARTS) {
		await store.put(parts[key], key);
	}
};

// THE LINK IT WAS LOADED FROM (Alex 12-07: a new college league made with
// the link in Global Settings still wore the plain uniforms and score bugs,
// because Global Settings kept the copy loaded the day before, before the
// file had them). Team Info loaded from a link and saved as loaded is kept
// up to date with the link: checked when the game opens, a New League page
// opens and before an Apply button puts it on a league (each at most every
// few minutes), and saved again when the file changed. A league still only
// gets it when it is made or a button is pressed. Edited by hand after
// loading, it's no longer the link's and stays as saved.

const CHECK_EVERY_MS = 5 * 60 * 1000;
let checkedAt = 0;
let checking: Promise<boolean> | undefined;

// A short fingerprint of the file's text, to tell whether it changed - or how
// much of it the game reads did (READS: one more each time it reads more of
// it, so the same file is read again).
const READS = 2;
const hashOf = (text: string) => {
	let h1 = 0x811c9dc5;
	let h2 = 0;
	for (let i = 0; i < text.length; i++) {
		const c = text.charCodeAt(i);
		h1 = Math.imul(h1 ^ c, 0x01000193);
		h2 = (Math.imul(h2, 31) + c) | 0;
	}
	return `${READS}.${(h1 >>> 0).toString(36)}${(h2 >>> 0).toString(36)}:${text.length}`;
};

const check = async (fallbackURL: string | undefined) => {
	let link = await getMetaAttribute("realTeamInfoLink");
	if (link === undefined) {
		// Saved before the link was kept (before 2026-12-07): the link in
		// Global Settings' box, if Team Info was saved at all.
		const saved =
			(await getMetaAttribute("realTeamInfo")) !== undefined ||
			(await getMetaAttribute("realSchoolInfo")) !== undefined;
		if (!saved || !fallbackURL) {
			return false;
		}
		link = { url: fallbackURL };
	}
	if (link === null) {
		return false;
	}
	let text;
	try {
		const response = await fetch(link.url, { cache: "no-cache" });
		if (!response.ok) {
			return false;
		}
		text = await response.text();
	} catch {
		// Offline: what was saved last.
		return false;
	}
	const hash = hashOf(text);
	if (hash === link.hash) {
		return false;
	}
	let parts;
	try {
		parts = parseRealTeamInfo(JSON.parse(text));
	} catch (error) {
		// A file that doesn't check out: the copy saved last stays.
		console.warn("Team Info link", error);
		return false;
	}
	await saveRealTeamInfo(parts);
	await idb.meta.put(
		"attributes",
		{ url: link.url, hash, at: Date.now() },
		"realTeamInfoLink",
	);
	return true;
};

// Whether the saved copy changed. `fallbackURL`: the link in Global
// Settings' box on this device. `now`: even if checked a moment ago.
export const refreshRealTeamInfo = async ({
	fallbackURL,
	now = false,
}: { fallbackURL?: string; now?: boolean } = {}) => {
	if (checking) {
		return checking;
	}
	if (!now && Date.now() - checkedAt < CHECK_EVERY_MS) {
		return false;
	}
	checking = check(fallbackURL).finally(() => {
		checkedAt = Date.now();
		checking = undefined;
	});
	return checking;
};

// A check under way finished (New League's create waits for the one its page
// started).
export const realTeamInfoChecked = async () => {
	await checking;
};
