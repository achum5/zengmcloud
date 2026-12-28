// WHAT SOMEBODY ASKED FOR WASN'T DONE, and why: an online league turned it away
// (worker/core/sync/refusals.ts).
//
// It is thrown, like anything else that couldn't be done. It used to say so in
// a message of its own and give the page nothing back, which is what a call
// that worked gives back too: "Signed" under "this wasn't done", a page left
// for the next one with what was typed in it gone, or one that broke on having
// expected an answer (12-28).
//
// So a page that does something after a call does that only when the call was
// done, and one that says what went wrong says this too. Whatever no page
// catches is said for it (ui/util/watchNotDone.ts).
export class NotDone extends Error {}

// (An error keeps no more than its message on its way from the worker.)
type Answer = { notDone: string };

export const answerOf = async (
	call: () => Promise<unknown>,
): Promise<unknown> => {
	try {
		return await call();
	} catch (error) {
		if (error instanceof NotDone) {
			const answer: Answer = { notDone: error.message };
			return answer;
		}
		throw error;
	}
};

export const readAnswer = <T>(answer: T): T => {
	const why = (answer as Partial<Answer> | undefined | null)?.notDone;
	if (why !== undefined) {
		throw new NotDone(why);
	}
	return answer;
};
