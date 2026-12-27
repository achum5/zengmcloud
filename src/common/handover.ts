// A SHARED WORKER NOBODY NEW CAN REACH. The browser puts it in the process of the
// tab that started it, and lets another page in through that tab's own thread: with
// that tab stuck (a page that never comes back out of something), the worker still
// runs, but no page opened or loaded again ever hears from it - and each of them
// that asks for it keeps it, and the stuck tab, alive. So such a page asks it, by
// another way in, to save and shut down, and starts one of its own under a new name
// (that process never lets go of the old one's).
export const HANDOVER_CHANNEL = "worker-handover";

// (Which worker: its file, so its build, and its name.)
export type HandoverMessage = {
	type: "there" | "here" | "leave" | "gone";
	path: string;
	name: string;
	// (Gone: the name of the one to come, the same for every page that waits.)
	next?: string;
};
