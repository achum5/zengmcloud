// UK Athletics' court drawing, cropped to the playing lines. Keep the
// drawing coordinates here so the measurements can be audited (rupp.md).
const blue = "#0033a0";

const Lane = () => (
	<g fill="white" transform="translate(344 432) rotate(90)">
		<circle r="35" fill="none" stroke="white" strokeWidth="2.5" />
		<g transform="scale(.94)">
			<path d="M-30-8 Q-25-23-10-29 V-10 H-15 V-17 L-21-9 -10 3 V29 Q-23 24-29 11 L-23 7 Q-21 13-17 16 V6Z" />
			<path d="M-7-30 Q0-32 8-30 V-18 L2-20 V-6 H7 V6 H2 V21 L8 19 V30 Q0 32-7 30Z" />
			<path d="M12-28 Q24-23 30-9 L24-4 Q23-11 19-15 V15 Q23 11 24 4 L30 9 Q24 23 12 28Z" />
		</g>
	</g>
);

const Wing = ({ x, y }: { x: number; y: number }) => (
	<g transform={`translate(${x} ${y})`} fill={blue} fontFamily="sans-serif">
		<path d="M23 24 89 0 78 23 83 7Z" />
		<text y="43" textLength="116" lengthAdjust="spacingAndGlyphs" fontSize="22">
			<tspan fontWeight="900">RUPP</tspan>ARENA
		</text>
		<text
			y="57"
			textLength="116"
			lengthAdjust="spacingAndGlyphs"
			fontSize="11"
			fontWeight="bold"
		>
			at Central Bank Center
		</text>
	</g>
);

export const RuppFloor = () => (
	<svg
		width="94"
		height="50"
		viewBox="164 109 1200 640"
		preserveAspectRatio="none"
	>
		<path
			fill="#874910"
			opacity=".19"
			d="M351 599 369 582 390 584 384 566 399 559 416 567 425 539 419 520 445 498 473 510 490 501 506 468 503 449 522 437 532 410 545 403 555 415 572 405 587 416 601 398 627 400 648 373 664 381 683 357 708 370 733 347 760 356 790 320 819 315 843 281 837 270 847 255 861 265 875 259 890 270 900 296 930 298 949 318 965 307 987 320 1016 302 1032 303 1046 328 1058 343 1052 361 1069 396 1082 421 1120 448 1090 479 1063 491 1041 520 1004 546 959 565 528 570 529 597Z"
		/>
		<Lane />
		<g transform="rotate(180 765 432)">
			<Lane />
		</g>
		<Wing x={866} y={167} />
		<Wing x={539} y={634} />
	</svg>
);
