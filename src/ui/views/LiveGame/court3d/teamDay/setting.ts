// THE TEAM'S DAY IN 3D: what a team is doing today - on its plane, in its
// locker room - on its roster (see TeamDay.tsx), on every device with a
// graphics card fit for it. No setting: on for everybody (Alex 2026-12-01).
//
// To look at one place on any day while it is worked on, by hand in the
// browser's console (no setting shows it): localStorage.teamDayTest = one of
// TEST_SCENES' keys, e.g. "warRoom"; removed, each team's day as its
// schedule has it again.

const TEST_KEY = "teamDayTest";

// Each place a team can be seen in: what it is called there.
export const TEST_SCENES = {
	plane: "Plane",
	bus: "Team bus",
	hotel: "Hotel lobby",
	locker: "Locker room",
	visitors: "Visitors' locker room",
	oldLocker: "Old locker room",
	shootaround: "Shootaround",
	gym: "Practice gym",
	roadGym: "Practice on the road",
	training: "Training room",
	warRoom: "War room",
	podium: "Exit interviews",
} as const;
export type TestScene = keyof typeof TEST_SCENES;
const isTest = (v: string | null): v is TestScene =>
	v !== null && Object.hasOwn(TEST_SCENES, v);

// Each team's day as its schedule has it - or, to look at one place, that
// on every team's roster whatever its day is.
export type TeamDayMode = "on" | TestScene;

// (Read once and kept. The old switch's key, "teamDay3d", is left alone:
// whatever it held, nobody is held to one place or kept from it now.)
let now: TeamDayMode | undefined;
export const teamDayMode = (): TeamDayMode => {
	if (now === undefined) {
		try {
			const kept = localStorage.getItem(TEST_KEY);
			now = isTest(kept) ? kept : "on";
		} catch {
			now = "on";
		}
	}
	return now;
};
