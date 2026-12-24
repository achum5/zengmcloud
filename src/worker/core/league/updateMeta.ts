import type { League } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, local } from "../../util/index.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";

// The school this device's user coaches, for the Leagues list: name, region
// and logo. Read before the meta transaction opens, which a read of the
// league's cache could otherwise outlast.
const coachedSchool = async () => {
	try {
		const userSid = g.get("collegeLevel") ? g.get("userSid") : undefined;
		const school =
			userSid === undefined ? undefined : await idb.cache.schools.get(userSid);
		if (!school) {
			return;
		}
		return {
			name: school.name,
			region: school.region,
			imgURL:
				school.imgURLSmall ??
				schoolLogo({
					sid: school.sid,
					abbrev: school.abbrev,
					imgURL: school.imgURL,
				}),
		};
	} catch {
		// (No league open.)
	}
};

const updateMeta = async (
	updates?: Partial<Exclude<League, "lid">>,
	lidInput?: number,
	noExtraStuff?: boolean,
) => {
	if (__NODE_ENV === "test") {
		return;
	}

	if (local.autoSave) {
		const school = noExtraStuff ? undefined : await coachedSchool();

		const tx = await idb.meta.transaction("leagues", "readwrite");

		const lid = lidInput ?? g.get("lid");
		const l = await tx.store.get(lid);
		if (!l) {
			throw new Error(`No league with lid ${lid} found`);
		}

		if (updates) {
			Object.assign(l, updates);
		}

		if (!noExtraStuff) {
			// Hacky try/catch, but basically want to ignore any errors from a g variable not being set
			try {
				if (g.get("lid") !== undefined) {
					// Upgrade
					l.startingSeason ??= g.get("startingSeason");

					// Just do this here, rather than figuring out when it should be updated exactly
					const teamInfo = g.get("teamInfoCache")[g.get("userTid")];
					if (teamInfo) {
						// (A cloud league is in multi-team mode with every league
						// mate's team - but this device plays as one of them, its
						// own userTid, so the league list shows that team.)
						const cloud =
							l.syncCode !== undefined || l.syncLeagueId !== undefined;
						if (g.get("userTids").length > 1 && !cloud) {
							l.teamName = "Multi Team Mode";
							l.teamRegion = "";
							l.imgURL = `https://zengm.com/files/logo-${__SPORT}.svg`;
						} else {
							l.teamName = teamInfo.name;
							l.teamRegion = teamInfo.region;
							l.imgURL = teamInfo.imgURLSmall ?? teamInfo.imgURL;
						}
					}

					// A school coached: in place of a pro team only watched
					// (spectator mode), or beside one the user runs.
					delete l.schoolName;
					delete l.schoolRegion;
					delete l.schoolImgURL;
					if (school) {
						if (g.getRaw("spectator")) {
							l.teamName = school.name;
							l.teamRegion = school.region;
							l.imgURL = school.imgURL;
						} else {
							l.schoolName = school.name;
							l.schoolRegion = school.region;
							l.schoolImgURL = school.imgURL;
						}
					}
				}
			} catch (error) {
				console.error(error);
			}
		}

		await Promise.all([tx.store.put(l), tx.done]);
	}
};

export default updateMeta;
