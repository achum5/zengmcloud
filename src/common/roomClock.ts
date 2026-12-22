// THE TIME, THE SAME ON EVERY DEVICE IN A LEAGUE.
//
// Auto play's real clock (leagueClock.ts) and the games played out by it
// (clockGame.ts) are worked out from the time, each device for itself - and
// phones' own clocks are seconds or minutes apart. So a device in a room asks
// the server what time it is (worker/core/sync/roomClock.ts), and everything
// on the league's clock reads roomNow: this device's clock, put right by how
// far out it was found to be. A device whose clock is right reads its own.
//
// The worker and each page keep a copy of the offset; the worker's is the one
// measured, and it hands it on (LocalStateUI mpClockOffset).

let offset = 0;

export const roomNow = () => Date.now() + offset;

export const getRoomClockOffset = () => offset;

export const setRoomClockOffset = (ms: number) => {
	offset = Number.isFinite(ms) ? ms : 0;
};

// How far out this device's clock is, after asking the server the time: the
// server read `serverAt` some moment between `sentAt` and `heardAt` here. As
// long as what we had falls within that, it stands - a clock that's right is
// left alone, however slow the answer - and otherwise the middle of it.
export const measuredOffset = (
	current: number,
	{
		sentAt,
		heardAt,
		serverAt,
	}: { sentAt: number; heardAt: number; serverAt: number },
) => {
	const least = serverAt - heardAt;
	const most = serverAt - sentAt;
	return current >= least && current <= most
		? current
		: Math.round((least + most) / 2);
};
