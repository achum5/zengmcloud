import g from "../../util/g.ts";
import { schoolTid } from "../../../common/college.ts";

// The school this device's college side is about: the one its user coaches,
// or coaching none, the one it follows (followSid, per device, like a
// spectator's userTid). Its games fill the scores bar, its news pops up, and
// the college dashboard is its page.
export const shownSchoolSid = () => {
	const sid = g.get("userSid") ?? g.get("followSid");
	return sid !== undefined && g.get("schoolInfoCache")[sid] ? sid : undefined;
};

// The schools whose news pops up here, as a pro team's for its user (the
// college level's userTids): those people here coach, and this device's own
// (coached or followed).
export const userSchoolTids = () => {
	const sids = new Set(g.get("collegeUserSids") ?? []);
	const userSid = shownSchoolSid();
	if (userSid !== undefined) {
		sids.add(userSid);
	}
	return new Set([...sids].map(schoolTid));
};
