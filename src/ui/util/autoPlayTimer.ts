import { create } from "zustand";
import type { LeagueClock } from "../../common/leagueClock.ts";
import type { ScheduleRule } from "../../common/scheduleTime.ts";

// THE HEADER'S AUTO PLAY TIMER as it stands (Controller/AutoPlayCountdown.tsx
// keeps it up), for the card it opens: when the next sim is, the league's
// clock when it runs on one, and the schedule behind them. Undefined while no
// timer is on screen.

export type AutoPlayTimer = {
	// The time it was last drawn at, so the card's numbers are the same.
	now: number;
	nextRunAt: number;
	clock: LeagueClock | undefined;
	rules: ScheduleRule[];
	// It's when the league goes on without whoever isn't ready, and no sim's.
	goesOn?: true;
	// The teams of the users a playoff night waits for, once it does.
	waiting?: number[];
};

export const useAutoPlayTimerStore = create<{
	timer: AutoPlayTimer | undefined;
}>(() => ({ timer: undefined }));
