// WHETHER THE GAME ON THIS DEVICE IS PUT AWAY.
//
// Each page of the game says when it is put away: hidden, on a phone or
// tablet (the UI's syncForegroundNudge.ts). Those are the devices that freeze
// a hidden page, and a frozen phone holding a ready-up step holds the whole
// room - so a device whose every page is put away lets the ones in use take a
// step first (stepTurn.ts). A desktop browser keeps a hidden tab's game
// running, so its pages never count as away. Nothing said yet counts as in
// use: a page that never reports is how every device behaved before this
// existed.

const inUse = new Set<number | undefined>();
const away = new Set<number | undefined>();

export const setPageAway = (isAway: boolean, hostID?: number) => {
	if (isAway) {
		inUse.delete(hostID);
		away.add(hostID);
	} else {
		away.delete(hostID);
		inUse.add(hostID);
	}
};

export const deviceAway = (): boolean => inUse.size === 0 && away.size > 0;
