import { create } from "zustand";

// Which game the Sportsbook is open on over the page (BookPopup.tsx).
export const useBookPopup = create<{ gid: number | undefined }>(() => ({
	gid: undefined,
}));

export const openBook = (gid: number) => {
	useBookPopup.setState({ gid });
};

export const closeBook = () => {
	useBookPopup.setState({ gid: undefined });
};
