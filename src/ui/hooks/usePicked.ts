import { startTransition, useOptimistic } from "react";

// A setting, shown as it was just picked while that is being saved: in an online
// league with a server of its own, it's there a moment later.
export const usePicked = <T>(
	value: T,
	save: (picked: T) => Promise<unknown>,
) => {
	const [shown, show] = useOptimistic(value);
	const pick = (picked: T) => {
		startTransition(async () => {
			show(picked);
			try {
				await save(picked);
			} catch (error) {
				// (Thrown here, it would take the page down.)
				void Promise.reject(error);
			}
		});
	};
	return [shown, pick] as const;
};
