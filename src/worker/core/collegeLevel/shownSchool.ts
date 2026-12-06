import g from "../../util/g.ts";

// The school this device's college side is about: the one its user coaches,
// or coaching none, the one it follows (followSid, per device, like a
// spectator's userTid). Its games fill the scores bar, its news pops up, and
// the college dashboard is its page.
export const shownSchoolSid = () => {
	const sid = g.get("userSid") ?? g.get("followSid");
	return sid !== undefined && g.get("schoolInfoCache")[sid] ? sid : undefined;
};
