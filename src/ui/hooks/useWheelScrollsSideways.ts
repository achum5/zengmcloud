import { useEffect } from "react";

// A strip wider than its place scrolls sideways with a mouse's wheel too, not
// only by touch or a trackpad.
export const useWheelScrollsSideways = (element: HTMLElement | null) => {
	useEffect(() => {
		if (!element) {
			return;
		}

		const handleWheel = (event: WheelEvent) => {
			if (
				element.scrollWidth <= element.clientWidth ||
				event.altKey ||
				event.ctrlKey ||
				event.metaKey ||
				event.shiftKey
			) {
				return;
			}

			// We're scrolling within the strip, not within the whole page
			event.preventDefault();

			element.scrollTo({
				// Normal mouse wheels are just deltaY, but trackpads (such as on Mac) can include both, and I think there's no way to tell if this event came from a device supporting two dimensional scrolling or not.
				left: element.scrollLeft + 2 * (event.deltaX + event.deltaY),
			});
		};

		element.addEventListener("wheel", handleWheel, { passive: false });

		return () => {
			element.removeEventListener("wheel", handleWheel);
		};
	}, [element]);
};
