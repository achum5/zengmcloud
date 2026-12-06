import { createWithEqualityFn } from "zustand/traditional";
import { safeLocalStorage } from "./safeLocalStorage.ts";

// "Include college" on a pro player's stat tables: his college lines in with
// his pro ones. One choice for every table, remembered on this device.

const KEY = "bbgmIncludeCollege";

const useStore = createWithEqualityFn<{ on: boolean }>(() => ({
	on: safeLocalStorage.getItem(KEY) === "1",
}));

export const useIncludeCollege = () => {
	const on = useStore((state) => state.on);
	const setOn = (value: boolean) => {
		useStore.setState({ on: value });
		safeLocalStorage.setItem(KEY, value ? "1" : "0");
	};
	return [on, setOn] as const;
};
