import { display, type FaceConfig, type Overrides } from "facesjs";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type { CSSProperties } from "react";
import { ownIds } from "../util/faceIds.ts";

// A FACE DRAWN IN THE PAGE: faces.js's own drawing (its Face, as it draws
// one: into this box, once it's in view if lazy), with the ids in it made
// its own (see faceIds.ts) - so no other face on the page, seen or not, can
// take a part of it away.
export const Face = ({
	className,
	face,
	ignoreDisplayErrors,
	lazy,
	overrides,
	style,
}: {
	className?: string;
	face: FaceConfig;
	ignoreDisplayErrors?: boolean;
	lazy?: boolean;
	overrides?: Overrides;
	style?: CSSProperties;
}) => {
	const box = useRef<HTMLDivElement>(null);

	// In view yet (a lazy face is drawn once it is).
	const [seen, setSeen] = useState(false);
	useEffect(() => {
		const el = box.current;
		if (!lazy || !el) {
			return;
		}
		const observer = new IntersectionObserver(([entry]) => {
			setSeen(entry?.isIntersecting ?? false);
		});
		observer.observe(el);
		return () => {
			observer.disconnect();
		};
	}, [lazy]);

	useLayoutEffect(() => {
		const el = box.current;
		if (!el || (lazy && !seen)) {
			return;
		}
		try {
			display(el, face, overrides);
		} catch (error) {
			if (!ignoreDisplayErrors) {
				throw error;
			}
		} finally {
			// (A face that failed partway too: what it drew of it.)
			ownIds(el);
		}
	}, [face, ignoreDisplayErrors, lazy, overrides, seen]);

	return <div className={className} ref={box} style={style} />;
};
