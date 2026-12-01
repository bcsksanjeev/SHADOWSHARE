import type { SVGProps } from "react";

interface ShadowGhostEmblemProps extends SVGProps<SVGSVGElement> {
  size?: number;
}

/**
 * Custom hooded shadow-ghost emblem for SHADOWSHARE.
 * Combines a dark obsidian cloak, deep-purple inner shadow,
 * silver rim highlights, and a subtle antique-gold crest ring.
 */
export function ShadowGhostEmblem({
  size = 36,
  ...props
}: ShadowGhostEmblemProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 64 64"
      fill="none"
      xmlns="http://www.w3.org/2000/svg"
      aria-label="SHADOWSHARE emblem"
      {...props}
    >
      <defs>
        <linearGradient id="ss-gold-ring" x1="8" y1="8" x2="56" y2="56" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#d8ba78" />
          <stop offset="50%" stopColor="#9f8247" />
          <stop offset="100%" stopColor="#c2a05a" />
        </linearGradient>
        <linearGradient id="ss-cloak" x1="32" y1="12" x2="32" y2="54" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#262636" />
          <stop offset="55%" stopColor="#15151e" />
          <stop offset="100%" stopColor="#0b0b10" />
        </linearGradient>
        <radialGradient id="ss-hood-void" cx="50%" cy="42%" r="45%">
          <stop offset="0%" stopColor="#1b1430" />
          <stop offset="100%" stopColor="#07070a" />
        </radialGradient>
      </defs>

      {/* Outer obsidian medallion */}
      <circle cx="32" cy="32" r="29" fill="#0d0d13" stroke="url(#ss-gold-ring)" strokeWidth="1.4" />
      <circle cx="32" cy="32" r="25.5" stroke="rgba(198, 204, 218, 0.14)" strokeWidth="0.75" />

      {/* Hooded cloak silhouette */}
      <path
        d="M32 12.5C24.4 12.5 19.2 18.4 17.5 26.8L14.2 44.5C13.9 46.2 15.1 47.6 16.7 47.3C19.6 46.7 21.8 48.2 24.4 49.6C26.8 50.9 29.3 49.4 32 49.4C34.7 49.4 37.2 50.9 39.6 49.6C42.2 48.2 44.4 46.7 47.3 47.3C48.9 47.6 50.1 46.2 49.8 44.5L46.5 26.8C44.8 18.4 39.6 12.5 32 12.5Z"
        fill="url(#ss-cloak)"
        stroke="#c6ccda"
        strokeOpacity="0.48"
        strokeWidth="1.2"
        strokeLinejoin="round"
      />

      {/* Inner hood void */}
      <path
        d="M32 17.5C26.7 17.5 23.2 22.1 22.8 28.4C22.5 32.8 25.6 36.8 32 37.6C38.4 36.8 41.5 32.8 41.2 28.4C40.8 22.1 37.3 17.5 32 17.5Z"
        fill="url(#ss-hood-void)"
        stroke="#6c4ab6"
        strokeOpacity="0.55"
        strokeWidth="1"
      />

      {/* Subtle spectral eyes */}
      <ellipse cx="28.3" cy="28.4" rx="1.6" ry="1.05" fill="#d8ba78" fillOpacity="0.9" />
      <ellipse cx="35.7" cy="28.4" rx="1.6" ry="1.05" fill="#d8ba78" fillOpacity="0.9" />

      {/* Center cloak clasp / geometric sigil */}
      <path
        d="M32 39.5L34.4 42.3L32 45.1L29.6 42.3L32 39.5Z"
        fill="#6c4ab6"
        stroke="#d8ba78"
        strokeWidth="0.9"
      />
    </svg>
  );
}
