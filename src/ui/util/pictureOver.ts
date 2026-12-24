import { useEffect } from "react";
import { create } from "zustand";

// A 3D GAME UP OVER THE PAGE (the Sportsbook's pop-up: see
// components/Sportsbook/BookPicture.tsx): the page's own, under it, stands
// still and says nothing till it's gone - and on a phone, which has room for
// one, it's let go of (LeagueHub/usePlaysHere.ts).
const usePicturesOver = create<{ n: number }>(() => ({ n: 0 }));

export const usePictureOver = (): boolean => usePicturesOver(({ n }) => n > 0);

// This one is, while it's here.
export const useOverPage = (over: boolean) => {
	useEffect(() => {
		if (!over) {
			return;
		}
		usePicturesOver.setState(({ n }) => ({ n: n + 1 }));
		return () => {
			usePicturesOver.setState(({ n }) => ({ n: n - 1 }));
		};
	}, [over]);
};
