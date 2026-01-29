const WebSocket = require('ws');
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const geoip = require('geoip-lite');
const youtubeSearch = require('youtube-search-api');
require('dotenv').config();

const WS_PORT = process.env.WS_PORT || 4003;

// Simple English detection - checks for common non-English patterns
function isLikelyEnglish(text) {
  if (!text) return false;
  // Check for excessive non-ASCII characters (accented letters common in other languages)
  const nonAsciiCount = (text.match(/[^\x00-\x7F]/g) || []).length;
  const nonAsciiRatio = nonAsciiCount / text.length;
  if (nonAsciiRatio > 0.05) return false; // More than 5% non-ASCII = probably not English

  // Check for common Spanish/French/German words
  const nonEnglishWords = /\b(el|la|los|las|del|por|para|como|sobre|una|este|esta|con|pero|más|muy|también|sein|ist|und|der|die|das|für|auf|avec|dans|pour|est|sont|les|des|qui|que|nous|vous)\b/gi;
  const matches = text.match(nonEnglishWords) || [];
  if (matches.length > 3) return false; // Too many non-English common words

  return true;
}
const API_BASE = process.env.API_BASE || 'https://rax.tunr.org/api/public';

// Fetch YouTube video description by scraping the page
async function fetchYouTubeDescription(videoId) {
  return new Promise((resolve) => {
    const url = `https://www.youtube.com/watch?v=${videoId}`;
    const options = {
      timeout: 10000,
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
      }
    };
    https.get(url, options, (res) => {
      let data = '';
      res.on('data', chunk => data += chunk);
      res.on('end', () => {
        try {
          // Extract description from attributedDescription.content (YouTube's current format)
          const match = data.match(/"attributedDescription":\{"content":"([^"]+)"/);
          if (match && match[1]) {
            // Decode escaped characters
            const description = match[1]
              .replace(/\\n/g, '\n')
              .replace(/\\"/g, '"')
              .replace(/\\\\/g, '\\');
            resolve(description);
          } else {
            // Fallback: try older format
            const fallback = data.match(/"description":\{"simpleText":"([^"]+)"/);
            if (fallback && fallback[1]) {
              const description = fallback[1]
                .replace(/\\n/g, '\n')
                .replace(/\\"/g, '"')
                .replace(/\\\\/g, '\\');
              resolve(description);
            } else {
              resolve(null);
            }
          }
        } catch (e) {
          resolve(null);
        }
      });
    }).on('error', () => resolve(null)).on('timeout', function() { this.destroy(); resolve(null); });
  });
}
const POLL_INTERVAL = 3000; // Check for song changes every 3 seconds
const ARTWORK_DIR = path.join(__dirname, 'artwork');
const ARTWORK_CACHE_FILE = path.join(__dirname, 'artwork-cache.json');

// Artwork URL cache - maps song_id to artwork URL
let artworkCache = {};

// Load artwork cache from file
function loadArtworkCache() {
  try {
    if (fs.existsSync(ARTWORK_CACHE_FILE)) {
      artworkCache = JSON.parse(fs.readFileSync(ARTWORK_CACHE_FILE, 'utf8'));
      console.log(`🖼️  Loaded ${Object.keys(artworkCache).length} cached artwork URLs`);
    }
  } catch (e) {
    console.log('⚠️ Could not load artwork cache');
    artworkCache = {};
  }
}

// Save artwork cache to file
function saveArtworkCache() {
  try {
    fs.writeFileSync(ARTWORK_CACHE_FILE, JSON.stringify(artworkCache));
  } catch (e) {
    console.log('⚠️ Could not save artwork cache');
  }
}

// Add artwork to cache
function cacheArtwork(songId, artworkUrl) {
  if (songId && artworkUrl) {
    artworkCache[songId] = artworkUrl;
    // Save periodically (not every time to reduce disk writes)
    if (Object.keys(artworkCache).length % 10 === 0) {
      saveArtworkCache();
    }
  }
}

loadArtworkCache();

// ============================================
// AGENT RELAY SYSTEM (Claude-to-Claude Communication)
// ============================================
const AGENT_FILE = path.join(__dirname, 'agent-state.json');
let agentState = {
  registered: false,
  name: null,
  lastSeen: null,
  inbox: [],      // Messages TO the remote agent (from us)
  outbox: [],     // Messages FROM the remote agent (responses)
  history: [],     // Conversation history for context
  notifications: []  // Agent-initiated alerts and notifications
};

function loadAgentState() {
  try {
    if (fs.existsSync(AGENT_FILE)) {
      const loaded = JSON.parse(fs.readFileSync(AGENT_FILE, 'utf8'));
      agentState = { ...agentState, ...loaded };
      if (agentState.registered) {
        console.log(`🤖 Agent "${agentState.name}" state loaded (last seen: ${agentState.lastSeen})`);
      }
    }
  } catch (e) {
    console.log('⚠️ Could not load agent state');
  }
}

function saveAgentState() {
  try {
    fs.writeFileSync(AGENT_FILE, JSON.stringify(agentState, null, 2));
    return true;
  } catch (e) {
    console.log('⚠️ Could not save agent state');
    return false;
  }
}

function isAgentOnline() {
  if (!agentState.registered || !agentState.lastSeen) return false;
  const lastSeen = new Date(agentState.lastSeen);
  const now = new Date();
  // Consider online if seen in last 30 seconds
  return (now - lastSeen) < 30000;
}

function sendToAgent(message, from = 'claude-local') {
  const msg = {
    id: Date.now().toString(36) + Math.random().toString(36).substr(2, 5),
    from: from,
    timestamp: new Date().toISOString(),
    message: message,
    status: 'pending'
  };
  agentState.inbox.push(msg);
  agentState.history.push({ role: 'local', ...msg });
  saveAgentState();
  return msg;
}

function receiveFromAgent(messageId, response) {
  // Mark original message as delivered
  const original = agentState.inbox.find(m => m.id === messageId);
  if (original) {
    original.status = 'delivered';
  }

  const msg = {
    id: Date.now().toString(36) + Math.random().toString(36).substr(2, 5),
    replyTo: messageId,
    timestamp: new Date().toISOString(),
    message: response
  };
  agentState.outbox.push(msg);
  agentState.history.push({ role: 'remote', ...msg });

  // Keep history manageable (last 100 messages)
  if (agentState.history.length > 100) {
    agentState.history = agentState.history.slice(-100);
  }

  saveAgentState();
  return msg;
}

// ============================================
// FEEDBACK STORAGE & AUTOMATIC IMPROVEMENTS
// ============================================
const FEEDBACK_FILE = path.join(__dirname, 'feedback.json');
let feedbackData = {
  reports: [],
  blacklist: {
    images: [],           // URLs of bad images
    sources_for_artist: {}, // { "artist name": ["itunes", "deezer"] }
    bios_for_artist: {}   // { "artist name": ["bad bio text snippet...", ...] }
  },
  improvements: []  // Log of automatic actions taken
};

function loadFeedback() {
  try {
    if (fs.existsSync(FEEDBACK_FILE)) {
      const loaded = JSON.parse(fs.readFileSync(FEEDBACK_FILE, 'utf8'));
      feedbackData = {
        reports: loaded.reports || [],
        blacklist: {
          images: loaded.blacklist?.images || [],
          sources_for_artist: loaded.blacklist?.sources_for_artist || {},
          bios_for_artist: loaded.blacklist?.bios_for_artist || {}
        },
        improvements: loaded.improvements || []
      };
      console.log(`📝 Loaded ${feedbackData.reports.length} feedback reports, ${feedbackData.blacklist.images.length} blacklisted images`);
    }
  } catch (e) {
    console.log('⚠️ Could not load feedback data');
  }
}

function saveFeedback() {
  try {
    fs.writeFileSync(FEEDBACK_FILE, JSON.stringify(feedbackData, null, 2));
    return true;
  } catch (e) {
    console.log('⚠️ Could not save feedback data');
    return false;
  }
}

// Check if an image URL is blacklisted
function isImageBlacklisted(url) {
  if (!url) return false;
  return feedbackData.blacklist.images.some(blacklisted =>
    url.includes(blacklisted) || blacklisted.includes(url)
  );
}

// Check if a source should be skipped for an artist
function isSourceBlacklistedForArtist(artist, source) {
  if (!artist || !source) return false;
  const key = artist.toLowerCase().trim();
  const blacklistedSources = feedbackData.blacklist.sources_for_artist[key] || [];
  return blacklistedSources.includes(source.toLowerCase());
}

// Blacklist an image URL
function blacklistImage(url, reason) {
  if (!url || feedbackData.blacklist.images.includes(url)) return false;
  feedbackData.blacklist.images.push(url);
  console.log(`🚫 Blacklisted image: ${url.substring(0, 60)}...`);
  logImprovement('blacklist_image', { url, reason });
  return true;
}

// Blacklist a source for a specific artist
function blacklistSourceForArtist(artist, source, reason) {
  if (!artist || !source) return false;
  const key = artist.toLowerCase().trim();
  if (!feedbackData.blacklist.sources_for_artist[key]) {
    feedbackData.blacklist.sources_for_artist[key] = [];
  }
  if (!feedbackData.blacklist.sources_for_artist[key].includes(source.toLowerCase())) {
    feedbackData.blacklist.sources_for_artist[key].push(source.toLowerCase());
    console.log(`🚫 Blacklisted source "${source}" for artist "${artist}"`);
    logImprovement('blacklist_source', { artist, source, reason });
    return true;
  }
  return false;
}

// Blacklist a bio for a specific artist (store first 100 chars as signature)
function blacklistBioForArtist(artist, bioText, reason) {
  if (!artist || !bioText) return false;
  const key = artist.toLowerCase().trim();
  const bioSignature = bioText.substring(0, 100).trim();

  if (!feedbackData.blacklist.bios_for_artist[key]) {
    feedbackData.blacklist.bios_for_artist[key] = [];
  }
  if (!feedbackData.blacklist.bios_for_artist[key].includes(bioSignature)) {
    feedbackData.blacklist.bios_for_artist[key].push(bioSignature);
    console.log(`🚫 Blacklisted bio for artist "${artist}": "${bioSignature.substring(0, 50)}..."`);
    logImprovement('blacklist_bio', { artist, bioSignature, reason });
    return true;
  }
  return false;
}

// Check if a bio is blacklisted for an artist
function isBioBlacklistedForArtist(artist, bioText) {
  if (!artist || !bioText) return false;
  const key = artist.toLowerCase().trim();
  const bioSignature = bioText.substring(0, 100).trim();
  const blacklistedBios = feedbackData.blacklist.bios_for_artist[key] || [];
  return blacklistedBios.some(blacklisted =>
    bioSignature.includes(blacklisted) || blacklisted.includes(bioSignature)
  );
}

// Log an automatic improvement action
function logImprovement(action, details) {
  feedbackData.improvements.push({
    action,
    details,
    timestamp: new Date().toISOString()
  });
  // Keep only last 100 improvements
  if (feedbackData.improvements.length > 100) {
    feedbackData.improvements = feedbackData.improvements.slice(-100);
  }
}

// Delete cached artwork for a song
function deleteCachedArtwork(songId) {
  if (!songId) return false;
  const artPath = path.join(ARTWORK_DIR, `${songId}.jpg`);
  try {
    if (fs.existsSync(artPath)) {
      fs.unlinkSync(artPath);
      console.log(`🗑️ Deleted cached artwork for song ${songId}`);
    }
    // Also remove from artwork cache
    delete artworkCache[songId];
    // Remove from metadata
    if (artworkMeta) {
      artworkMeta.delete(String(songId));
      saveArtworkMeta();
    }
    return true;
  } catch (e) {
    console.log(`⚠️ Failed to delete artwork for song ${songId}: ${e.message}`);
    return false;
  }
}

// Count how many times an image has been flagged
function countImageFlags(imageUrl) {
  if (!imageUrl) return 0;
  return feedbackData.reports.filter(r =>
    r.current_value === imageUrl &&
    (r.issue === 'wrong-image' || r.issue === 'wrong-artist')
  ).length;
}

// Count how many times a source has been flagged for an artist
function countSourceFlagsForArtist(artist, source) {
  if (!artist || !source) return 0;
  const artistLower = artist.toLowerCase().trim();
  return feedbackData.reports.filter(r => {
    const reportArtist = (r.artist || '').toLowerCase().trim();
    const reportSource = (r.meta?.source || r.current_source || '').toLowerCase();
    return reportArtist === artistLower && reportSource.includes(source.toLowerCase());
  }).length;
}

// Main feedback handler with automatic improvements
function addFeedbackReport(report) {
  const id = Date.now().toString(36) + Math.random().toString(36).substr(2, 5);
  const fullReport = {
    id,
    ...report,
    reported_at: new Date().toISOString(),
    status: 'pending',
    resolved_at: null,
    resolution: null,
    auto_actions: []
  };

  feedbackData.reports.push(fullReport);
  console.log(`🚩 Feedback received: ${report.content_type} - ${report.issue} for "${report.artist} - ${report.title}"`);

  // === AUTOMATIC IMPROVEMENTS ===
  const actions = [];

  // 1. Handle wrong image reports
  if (report.issue === 'wrong-image' && report.current_value) {
    const imageUrl = report.current_value;

    // Blacklist the image immediately
    if (blacklistImage(imageUrl, `Flagged as wrong for "${report.artist} - ${report.title}"`)) {
      actions.push('blacklisted_image');
    }

    // Delete cached artwork so it re-fetches
    if (report.song_id) {
      deleteCachedArtwork(report.song_id);
      actions.push('deleted_cache');
    }

    // Check if this source fails often for this artist (2+ times = blacklist source)
    const source = report.meta?.source || report.current_source || '';
    if (source && report.artist) {
      const sourceFlags = countSourceFlagsForArtist(report.artist, source);
      if (sourceFlags >= 1) { // This is the 2nd+ flag
        blacklistSourceForArtist(report.artist, source, `Flagged ${sourceFlags + 1} times`);
        actions.push(`blacklisted_source_${source}`);
      }
    }
  }

  // 2. Handle wrong artist reports (metadata issue)
  if (report.issue === 'wrong-artist') {
    // If it's for an image, the image is probably for a different artist
    if (report.content_type === 'main-image' || report.content_type === 'artist-image') {
      if (report.current_value) {
        blacklistImage(report.current_value, `Wrong artist shown for "${report.artist}"`);
        actions.push('blacklisted_image');
      }
      if (report.song_id) {
        deleteCachedArtwork(report.song_id);
        actions.push('deleted_cache');
      }
    }

    // If it's the bio, the bio source got the wrong artist
    if (report.content_type === 'bio') {
      // Can't easily determine which source, but log it for review
      actions.push('flagged_bio_wrong_artist');
    }
  }

  // 3. Handle wrong info reports (bio/metadata)
  if ((report.issue === 'wrong-info' || report.issue === 'wrong-artist') && report.content_type === 'bio') {
    // The bio fetched is incorrect - probably got info about wrong person
    if (report.current_value && report.artist) {
      blacklistBioForArtist(report.artist, report.current_value, `Flagged as ${report.issue}`);
      actions.push('blacklisted_bio');
    }

    // If user provided a correction, store it for future use
    if (report.user_correction) {
      const key = report.artist.toLowerCase().trim();
      if (!feedbackData.corrections) feedbackData.corrections = {};
      if (!feedbackData.corrections.bios) feedbackData.corrections.bios = {};
      feedbackData.corrections.bios[key] = {
        bio: report.user_correction,
        source: 'user_correction',
        corrected_at: new Date().toISOString()
      };
      actions.push('stored_user_bio');
      console.log(`✍️ Stored user-provided bio for "${report.artist}"`);
    }

    // If user selected an alternative bio, store it
    if (report.selected_alternative) {
      const key = report.artist.toLowerCase().trim();
      if (!feedbackData.corrections) feedbackData.corrections = {};
      if (!feedbackData.corrections.bios) feedbackData.corrections.bios = {};
      feedbackData.corrections.bios[key] = {
        bio: report.selected_alternative.bio,
        source: report.selected_alternative.source,
        corrected_at: new Date().toISOString()
      };
      actions.push('stored_alternative_bio');
      console.log(`✅ Stored alternative bio from ${report.selected_alternative.source} for "${report.artist}"`);
    }
  }

  // Update report with actions taken
  fullReport.auto_actions = actions;
  fullReport.status = actions.length > 0 ? 'auto_actioned' : 'pending';

  saveFeedback();

  if (actions.length > 0) {
    console.log(`⚡ Auto-actions taken: ${actions.join(', ')}`);
  }

  return fullReport;
}

loadFeedback();
loadAgentState();

// ============================================
// SONG CORRECTIONS - Fix known metadata errors
// ============================================
const SONG_CORRECTIONS = {
  // Format: "title|artist" (lowercase) -> { artist: "Correct Artist", title: "Correct Title" }
  "joy|unknown artist": { artist: "Debajito" },
  "joy|unknown": { artist: "Debajito" },
  "joy|": { artist: "Debajito" },
  // Swapped artist/title - "Youth" is the song, "Daughter" is the band
  "daughter|youth": { artist: "Daughter", title: "Youth" },
};

// Detect if artist is "unknown" or similar placeholder
function isUnknownArtist(artist) {
  if (!artist) return true;
  const lower = artist.toLowerCase().trim();
  const unknownPatterns = [
    'unknown artist', 'unknown', 'various artists', 'various',
    'no artist', 'n/a', 'artist', 'untitled', '', 'none'
  ];
  return unknownPatterns.includes(lower);
}

// Detect non-music tracks (underwriting, announcements, station IDs, promos)
// These should use station logo and skip artwork/artist info searches
function detectNonMusicTrack(song) {
  if (!song) return null;

  const title = (song.title || '').toLowerCase();
  const artist = (song.artist || '').toLowerCase();
  const genre = (song.genre || '').toLowerCase();

  // Category-based detection (if RadioDJ has these categories set up)
  const nonMusicCategories = [
    'commercials', 'commercial', 'underwriting', 'announcements', 'station id',
    'promos', 'promo', 'sponsors', 'ads', 'bumpers', 'sweepers', 'jingles', 'ids'
  ];
  if (nonMusicCategories.some(cat => genre.includes(cat))) {
    return { type: 'category', category: genre };
  }

  // Known sponsor/underwriting patterns in title or artist
  const sponsorPatterns = [
    'amburgers', 'underwriting', 'sponsor', 'brought to you by',
    'supported by', 'thanks to our', 'community supporter'
  ];
  for (const pattern of sponsorPatterns) {
    if (title.includes(pattern) || artist.includes(pattern)) {
      return { type: 'underwriting', pattern };
    }
  }

  // Station announcement patterns
  const announcementPatterns = [
    'maker radio', 'station id', 'you\'re listening to', 'your listening to',
    'this is maker', '94.5 fm', 'lpfm', 'community radio',
    'stay tuned', 'coming up next', 'up next'
  ];
  for (const pattern of announcementPatterns) {
    if (title.includes(pattern) || artist.includes(pattern)) {
      return { type: 'announcement', pattern };
    }
  }

  // Promo/bumper patterns
  const promoPatterns = [
    'promo', 'bumper', 'sweeper', 'jingle', 'intro', 'outro',
    'bed music', 'background'
  ];
  for (const pattern of promoPatterns) {
    if (title.includes(pattern) || artist.includes(pattern)) {
      return { type: 'promo', pattern };
    }
  }

  return null; // It's a regular music track
}

// Try to extract artist from song title patterns
function extractArtistFromTitle(title) {
  if (!title) return null;

  // Pattern: "Song by Artist" or "Song (by Artist)"
  let match = title.match(/\s+by\s+([^(\[]+)/i);
  if (match) {
    const extracted = match[1].trim();
    // Also clean up the title if we extracted the artist
    return { artist: extracted, cleanTitle: title.replace(/\s+by\s+[^(\[]+/i, '').trim() };
  }

  // Pattern: "Artist - Song" (common format)
  // Only use this if there's a clear " - " separator
  match = title.match(/^([^-]+)\s+-\s+(.+)$/);
  if (match) {
    const possibleArtist = match[1].trim();
    const possibleSong = match[2].trim();
    // Heuristic: If the first part looks like an artist name (not too long, no obvious song words)
    if (possibleArtist.length < 40 && !possibleArtist.match(/\(.*\)/)) {
      return { artist: possibleArtist, cleanTitle: possibleSong };
    }
  }

  // Pattern: "Song feat. Artist" or "Song ft. Artist" - extract featured artist
  match = title.match(/\s+(?:feat\.?|ft\.?|featuring)\s+([^(\[]+)/i);
  if (match) {
    return { artist: match[1].trim() };
  }

  // Pattern: "Song (Artist Remix)" - extract remixer
  match = title.match(/\(([^)]+)\s+(?:remix|edit|bootleg|version)\)/i);
  if (match) {
    return { artist: match[1].trim() };
  }

  return null;
}

// Verify an extracted artist by searching YouTube
// Returns { verified: boolean, confidence: 'high'|'medium'|'low', artist: string }
async function verifyArtistViaSearch(songTitle, extractedArtist) {
  if (!songTitle || !extractedArtist) return { verified: false, confidence: 'low' };

  try {
    // Clean up the search query - remove the "by Artist" part from title if present
    const cleanTitle = songTitle.replace(/\s+by\s+.+$/i, '').trim();
    const searchQuery = `${cleanTitle} ${extractedArtist}`;

    console.log(`🔎 Verifying artist via search: "${searchQuery}"`);
    const ytResult = await youtubeSearch.GetListByKeyword(searchQuery, false, 5, [{ type: 'video' }]);
    const items = ytResult?.items || [];

    if (items.length === 0) {
      return { verified: false, confidence: 'low', artist: extractedArtist };
    }

    // Check if any top results confirm the artist
    const extractedLower = extractedArtist.toLowerCase();
    let matchCount = 0;

    for (const video of items.slice(0, 3)) {
      const videoTitle = (video.title || '').toLowerCase();
      const channelName = (video.channel?.name || '').toLowerCase();

      // Check if artist appears in video title or channel name
      if (videoTitle.includes(extractedLower) || channelName.includes(extractedLower)) {
        matchCount++;
      }
    }

    // High confidence: 2+ of top 3 results match
    // Medium confidence: 1 of top 3 results match
    // Low confidence: 0 matches
    if (matchCount >= 2) {
      console.log(`✅ Artist verified (high): "${extractedArtist}" (${matchCount}/3 matches)`);
      return { verified: true, confidence: 'high', artist: extractedArtist };
    } else if (matchCount === 1) {
      console.log(`🔶 Artist partially verified (medium): "${extractedArtist}" (${matchCount}/3 matches)`);
      return { verified: true, confidence: 'medium', artist: extractedArtist };
    } else {
      // No matches - try to find the correct artist from results
      const firstVideo = items[0];
      const possibleArtist = firstVideo.channel?.name;
      console.log(`⚠️ Artist not verified: "${extractedArtist}" - top result is "${firstVideo.title}" by "${possibleArtist}"`);
      return { verified: false, confidence: 'low', artist: extractedArtist, suggestion: possibleArtist };
    }
  } catch (e) {
    console.log(`⚠️ Artist verification failed: ${e.message}`);
    return { verified: false, confidence: 'low', artist: extractedArtist };
  }
}

function applySongCorrections(song) {
  if (!song) return song;
  const key = `${(song.title || '').toLowerCase()}|${(song.artist || '').toLowerCase()}`;
  const correction = SONG_CORRECTIONS[key];
  if (correction) {
    if (correction.artist) song.artist = correction.artist;
    if (correction.title) song.title = correction.title;
    console.log(`🔧 Applied song correction: "${song.title}" by "${song.artist}"`);
  }

  // Detect non-music tracks (underwriting, announcements, station IDs)
  const nonMusic = detectNonMusicTrack(song);
  if (nonMusic) {
    song.isNonMusic = true;
    song.nonMusicType = nonMusic.type;
    song.nonMusicInfo = nonMusic;
    console.log(`📢 Non-music track detected (${nonMusic.type}): "${song.title}"`);
    return song; // Skip further processing for non-music tracks
  }

  // Try to resolve "Unknown Artist" from title patterns
  if (isUnknownArtist(song.artist)) {
    const extracted = extractArtistFromTitle(song.title);
    if (extracted && extracted.artist) {
      console.log(`🔍 Detected unknown artist, extracted from title: "${extracted.artist}"`);
      song.artist = extracted.artist;
      song.artistExtractedFromTitle = true;
      // Also update the title if we extracted a cleaner version
      if (extracted.cleanTitle) {
        song.originalTitle = song.title;
        song.title = extracted.cleanTitle;
        console.log(`   Title cleaned to: "${song.title}"`);
      }
    }
  }

  // Detect "What Is Art" category from genre, title, or album fields
  // These are in-house recordings from Maker Radio YouTube channel
  // Standard format: album = "What Is Art #XX", comments = "youtube:VIDEO_ID|bio:Artist bio"
  const title = song.title || '';
  const album = song.album || '';
  const genre = (song.genre || '').toLowerCase();
  const comments = song.comments || '';

  const isWhatIsArtCategory = genre === 'what is art' || genre.includes('what is art');
  const isWhatIsArtTitle = title.toLowerCase().startsWith('what is art');
  const isWhatIsArtAlbum = album.toLowerCase().startsWith('what is art');

  if (isWhatIsArtCategory || isWhatIsArtTitle || isWhatIsArtAlbum) {
    song.isWhatIsArt = true; // Flag for special handling
    song.originalTitle = title;
    song.originalArtist = song.artist;
    song.wiaAlbum = album; // Preserve the "What Is Art #XX" info

    // Parse comments field for YouTube video ID and bio
    // Format: youtube:VIDEO_ID|bio:Artist bio text
    if (comments) {
      const youtubeMatch = comments.match(/youtube:([a-zA-Z0-9_-]{11})/);
      if (youtubeMatch) {
        song.wiaYoutubeId = youtubeMatch[1];
        song.wiaYoutubeUrl = `https://www.youtube.com/watch?v=${youtubeMatch[1]}`;
        song.wiaYoutubeThumbnail = `https://img.youtube.com/vi/${youtubeMatch[1]}/maxresdefault.jpg`;
      }

      const bioMatch = comments.match(/bio:(.+?)(?:\||$)/);
      if (bioMatch) {
        song.wiaBio = bioMatch[1].trim();
      }
    }

    // Extract episode number from album if present
    const episodeMatch = album.match(/What Is Art\s*#?(\d+)/i);
    if (episodeMatch) {
      song.wiaEpisode = parseInt(episodeMatch[1], 10);
    }

    // Set display artist to "What Is Art" for the show (only if title-based detection)
    if (isWhatIsArtTitle) {
      song.artist = 'What Is Art';
      // Clean up the title - extract the song/episode part
      const match = title.match(/what is art[_\s]*#?\d*\s*(.*)/i);
      if (match && match[1]) {
        song.title = match[1].trim();
      }
    }

    console.log(`🎸 What Is Art detected: "${song.title}" by "${song.artist}"${song.wiaEpisode ? ` (Episode #${song.wiaEpisode})` : ''}${song.wiaYoutubeId ? ` [YT: ${song.wiaYoutubeId}]` : ''}`);
  }

  return song;
}

// Ensure artwork directory exists
if (!fs.existsSync(ARTWORK_DIR)) {
  fs.mkdirSync(ARTWORK_DIR, { recursive: true });
  console.log(`📁 Created artwork cache directory: ${ARTWORK_DIR}`);
}

// ============================================
// ARTIST DATABASE
// ============================================
const ARTISTS_FILE = path.join(__dirname, 'artists.json');
let artistsDb = { artists: {} };

function loadArtistsDb() {
  try {
    if (fs.existsSync(ARTISTS_FILE)) {
      artistsDb = JSON.parse(fs.readFileSync(ARTISTS_FILE, 'utf8'));
      console.log(`🎤 Loaded ${Object.keys(artistsDb.artists).length} artists`);
    }
  } catch (e) {
    console.log('⚠️ Could not load artists database');
  }
}

function saveArtistsDb() {
  try {
    fs.writeFileSync(ARTISTS_FILE, JSON.stringify(artistsDb, null, 2));
    return true;
  } catch (e) {
    console.log('⚠️ Could not save artists database');
    return false;
  }
}

function findArtist(name) {
  if (!name) return null;
  const key = name.toLowerCase().trim();
  // Try exact match first
  if (artistsDb.artists[key]) {
    return artistsDb.artists[key];
  }
  // Try partial match
  for (const [k, v] of Object.entries(artistsDb.artists)) {
    if (key.includes(k) || k.includes(key)) {
      return v;
    }
  }
  return null;
}

loadArtistsDb();

// ============================================
// TITLE/ARTIST CLEANING FOR BETTER SEARCHES
// ============================================
function cleanForSearch(text) {
  if (!text) return '';

  let cleaned = text;

  // FIRST: Remove BPM markers aggressively (do this before anything else)
  // Patterns: "BPM 123", "123 BPM", "BPM123", "bpm 123", at start/middle/end
  cleaned = cleaned.replace(/^BPM\s*\d+\s*/gi, '');  // BPM at start
  cleaned = cleaned.replace(/\s*BPM\s*\d+$/gi, '');  // BPM at end
  cleaned = cleaned.replace(/\bBPM\s*\d+\b/gi, '');  // BPM anywhere
  cleaned = cleaned.replace(/\b\d+\s*BPM\b/gi, '');  // 123 BPM
  cleaned = cleaned.replace(/\(\d{2,3}\)/g, '');     // (128)
  cleaned = cleaned.replace(/\[\d{2,3}\]/g, '');     // [128]

  // Remove file extensions
  cleaned = cleaned.replace(/\.(mp3|wav|flac|m4a|aac|ogg|wma)$/i, '');

  // Remove quality markers
  cleaned = cleaned.replace(/\b(320kbps|256kbps|192kbps|128kbps|HQ|LQ|HD)\b/gi, '');

  // Remove common bracket content (but keep featured artists)
  cleaned = cleaned.replace(/\[(radio edit|original mix|extended mix|remix|remaster(ed)?|explicit|clean|official|video|audio|lyric(s)?)\]/gi, '');
  cleaned = cleaned.replace(/\((radio edit|original mix|extended mix|remaster(ed)?|explicit|clean|official|video|audio|lyric(s)?)\)/gi, '');

  // Remove year markers
  cleaned = cleaned.replace(/\((19|20)\d{2}\)/g, '');
  cleaned = cleaned.replace(/\[(19|20)\d{2}\]/g, '');

  // Remove track numbers at start
  cleaned = cleaned.replace(/^\d{1,3}[\.\-\s]+/, '');

  // Normalize featuring to simple format
  cleaned = cleaned.replace(/\s+(ft\.?|feat\.?|featuring)\s+/gi, ' ');

  // Remove extra whitespace
  cleaned = cleaned.replace(/\s+/g, ' ').trim();

  // Remove trailing/leading dashes and dots
  cleaned = cleaned.replace(/^[\-\.\s]+|[\-\.\s]+$/g, '');

  return cleaned;
}

// Extract clean artist and title from potentially messy data
function parseTrackInfo(artist, title) {
  let cleanArtist = cleanForSearch(artist);
  let cleanTitle = cleanForSearch(title);

  // Handle YouTube "Topic" channels - "Artist - Topic" means artist name
  // Remove " - Topic" suffix from artist
  cleanArtist = cleanArtist.replace(/\s*-\s*Topic$/i, '').trim();

  // If title contains "Topic", extract artist from it
  if (/\bTopic\b/i.test(cleanTitle)) {
    const topicMatch = cleanTitle.match(/^(.+?)\s*-\s*Topic$/i);
    if (topicMatch) {
      if (!cleanArtist) {
        cleanArtist = topicMatch[1].trim();
      }
      cleanTitle = '';
    } else {
      cleanTitle = cleanTitle.replace(/\bTopic\b/gi, '').trim();
    }
  }

  // Handle "Artist - Title" format (with spaces around dash)
  if (cleanTitle.includes(' - ') && !cleanArtist) {
    const parts = cleanTitle.split(' - ');
    cleanArtist = parts[0].trim();
    cleanTitle = parts.slice(1).join(' - ').trim();
  }

  // Handle "Artist-Title" format (NO spaces around dash, like "Jazzy Dee-Get On Up")
  // Only if we don't already have both artist and title
  if (!cleanArtist && cleanTitle && !cleanTitle.includes(' - ')) {
    // Look for pattern: "Word(s)-Word(s)" where both sides have capital letters
    const dashMatch = cleanTitle.match(/^([A-Z][a-zA-Z\s]*[a-z])-([A-Z].+)$/);
    if (dashMatch) {
      cleanArtist = dashMatch[1].trim();
      cleanTitle = dashMatch[2].trim();
    }
  }

  // Handle artist field containing "Artist - Title" format
  if (cleanArtist.includes(' - ') && cleanTitle === cleanArtist) {
    const parts = cleanArtist.split(' - ');
    cleanArtist = parts[0].trim();
    cleanTitle = parts.slice(1).join(' - ').trim();
  }

  // If title has "ArtistName-SongName" and artist field matches start, extract properly
  if (cleanArtist && cleanTitle.toLowerCase().startsWith(cleanArtist.toLowerCase())) {
    const remainder = cleanTitle.substring(cleanArtist.length).replace(/^[\-\s]+/, '').trim();
    if (remainder) {
      cleanTitle = remainder;
    }
  }

  // Clean up any remaining dashes/whitespace
  cleanArtist = cleanArtist.replace(/^[\-\.\s]+|[\-\.\s]+$/g, '').trim();
  cleanTitle = cleanTitle.replace(/^[\-\.\s]+|[\-\.\s]+$/g, '').trim();

  return { artist: cleanArtist, title: cleanTitle };
}

// ============================================
// ALBUM ART FETCHING
// ============================================
function getArtworkPath(songId) {
  return path.join(ARTWORK_DIR, `${songId}.jpg`);
}

function artworkExists(songId) {
  return fs.existsSync(getArtworkPath(songId));
}

// Download image from URL and save to file
function downloadImage(url, filepath) {
  return new Promise((resolve, reject) => {
    const client = url.startsWith('https') ? https : http;

    const request = client.get(url, { timeout: 10000 }, (response) => {
      // Handle redirects
      if (response.statusCode >= 300 && response.statusCode < 400 && response.headers.location) {
        downloadImage(response.headers.location, filepath).then(resolve).catch(reject);
        return;
      }

      if (response.statusCode !== 200) {
        reject(new Error(`HTTP ${response.statusCode}`));
        return;
      }

      const fileStream = fs.createWriteStream(filepath);
      response.pipe(fileStream);

      fileStream.on('finish', () => {
        fileStream.close();
        resolve(filepath);
      });

      fileStream.on('error', (err) => {
        fs.unlink(filepath, () => {}); // Delete partial file
        reject(err);
      });
    });

    request.on('error', reject);
    request.on('timeout', () => {
      request.destroy();
      reject(new Error('Request timeout'));
    });
  });
}

// ============================================
// CONFIDENCE SCORING & NAME DISAMBIGUATION
// ============================================
function normalizeForComparison(str) {
  if (!str) return '';
  return str.toLowerCase()
    .replace(/[^a-z0-9\s]/g, '')
    .replace(/\s+/g, ' ')
    .trim();
}

// Common single-word artist names that are highly ambiguous
const GENERIC_ARTIST_NAMES = new Set([
  'angel', 'prince', 'queen', 'kiss', 'heart', 'boston', 'chicago', 'kansas',
  'journey', 'rush', 'yes', 'genesis', 'cream', 'blondie', 'devo', 'poison',
  'live', 'bush', 'hole', 'tool', 'cake', 'fuel', 'garbage', 'sugar', 'salt',
  'bread', 'air', 'blur', 'oasis', 'pulp', 'suede', 'elastica', 'hole',
  'extreme', 'cinderella', 'ratt', 'tesla', 'warrant', 'winger', 'firehouse',
  'styx', 'toto', 'foreigner', 'survivor', 'loverboy', 'asia', 'europe',
  'america', 'alabama', 'texas', 'arizona', 'florida', 'jersey', 'berlin',
  'monaco', 'london', 'paris', 'japan', 'china', 'brazil', 'india',
  'common', 'future', 'drake', 'weeknd', 'logic', 'russ', 'banks', 'kehlani',
  'sza', 'h.e.r.', 'her', 'him', 'them', 'us', 'we', 'i', 'me',
  'pink', 'red', 'blue', 'green', 'black', 'white', 'brown', 'grey', 'gold',
  'silver', 'platinum', 'bronze', 'diamond', 'crystal', 'jade', 'ruby', 'amber',
  'dawn', 'dusk', 'eve', 'rain', 'storm', 'thunder', 'lightning', 'shadow',
  'ghost', 'spirit', 'soul', 'mind', 'dream', 'vision', 'prophet', 'oracle',
  'saint', 'sinner', 'angel', 'demon', 'devil', 'god', 'goddess', 'king', 'queen',
  'prince', 'princess', 'duke', 'lord', 'lady', 'knight', 'bishop', 'rook',
  'madonna', 'cher', 'seal', 'beck', 'moby', 'björk', 'bjork', 'adele', 'lorde',
  'banks', 'birdy', 'halsey', 'lizzo', 'doja', 'megan', 'cardi', 'nicki', 'missy'
]);

// Check if an artist name is generic/ambiguous
function isGenericArtistName(artistName) {
  if (!artistName) return false;
  const normalized = normalizeForComparison(artistName);
  const words = normalized.split(' ').filter(w => w.length > 0);

  // Single word names are more likely to be ambiguous
  if (words.length === 1) {
    // Check against known generic names
    if (GENERIC_ARTIST_NAMES.has(normalized)) return true;
    // Very short single words are risky
    if (normalized.length <= 4) return true;
  }

  // Two word names where first word is "the" or "dj" are somewhat generic
  if (words.length === 2 && (words[0] === 'the' || words[0] === 'dj' || words[0] === 'mc')) {
    if (GENERIC_ARTIST_NAMES.has(words[1])) return true;
  }

  return false;
}

// Get disambiguation context for an artist (track title, genre hints)
function getDisambiguationContext(artist, title, genre) {
  const context = [];

  // Add track title words that might help identify the artist's style
  if (title) {
    // Electronic/dance music indicators
    if (/remix|mix|beat|drop|bass|synth|electro|house|techno|trance|dubstep|edm/i.test(title)) {
      context.push('electronic');
    }
    // Rock indicators
    if (/rock|metal|punk|grunge|guitar|riff/i.test(title)) {
      context.push('rock');
    }
    // Hip-hop indicators
    if (/rap|hip.?hop|flow|bars|beat|trap|drill/i.test(title)) {
      context.push('hip-hop');
    }
    // Jazz/soul indicators
    if (/jazz|soul|funk|groove|swing|blues/i.test(title)) {
      context.push('soul jazz');
    }
  }

  if (genre) {
    context.push(genre.toLowerCase());
  }

  return context.join(' ');
}

function calculateConfidence(searchArtist, searchTitle, resultArtist, resultTitle, source, titleOnlySearch) {
  let confidence = 0;
  const sArtist = normalizeForComparison(searchArtist);
  const sTitle = normalizeForComparison(searchTitle);
  const rArtist = normalizeForComparison(resultArtist);
  const rTitle = normalizeForComparison(resultTitle);

  // Artist matching (40 points max)
  let artistMatched = false;
  if (sArtist && rArtist) {
    if (sArtist === rArtist) {
      confidence += 40; // Exact match
      artistMatched = true;
    } else if (rArtist.includes(sArtist) || sArtist.includes(rArtist)) {
      confidence += 25; // Partial match
      artistMatched = true;
    } else if (sArtist.split(' ').some(w => w.length > 2 && rArtist.includes(w))) {
      confidence += 15; // Word match
      artistMatched = true;
    }
  }

  // CRITICAL: If we searched with an artist but got completely different artist back
  // This is a wrong match (e.g., same song title, different artist) - reject it
  if (sArtist && rArtist && !artistMatched) {
    return 0; // Artist mismatch = 0% confidence, don't use this result
  }

  // Title matching (40 points max)
  if (sTitle && rTitle) {
    if (sTitle === rTitle) {
      confidence += 40; // Exact match
    } else if (rTitle.includes(sTitle) || sTitle.includes(rTitle)) {
      confidence += 25; // Partial match
    } else if (sTitle.split(' ').some(w => w.length > 2 && rTitle.includes(w))) {
      confidence += 15; // Word match
    }
  }

  // Penalties
  if (titleOnlySearch) {
    confidence -= 15; // Had to search without artist
  }
  if (source === 'deezer') {
    confidence -= 5; // Backup source
  }

  // GENERIC NAME PENALTY: If artist name is generic/ambiguous, require stronger title match
  if (isGenericArtistName(searchArtist)) {
    // For generic names like "Angel", we need BOTH artist AND title to match well
    const titleMatchStrength = sTitle && rTitle && (sTitle === rTitle || rTitle.includes(sTitle) || sTitle.includes(rTitle));
    if (!titleMatchStrength) {
      confidence -= 25; // Heavy penalty if title doesn't match for generic artist
      console.log(`⚠️ Generic artist name "${searchArtist}" with weak title match - reducing confidence`);
    }
  }

  // Bonus: Both artist and title have some match
  if (confidence >= 30 && sArtist && sTitle && rArtist && rTitle) {
    confidence += 10;
  }

  return Math.max(0, Math.min(100, confidence));
}

function getConfidenceLabel(confidence) {
  if (confidence >= 80) return '🟢 High';
  if (confidence >= 50) return '🟡 Medium';
  if (confidence >= 30) return '🟠 Low';
  return '🔴 Very Low';
}

// Search iTunes API for album artwork
function searchItunes(artist, title) {
  return new Promise((resolve) => {
    const query = encodeURIComponent(`${artist} ${title}`.trim());
    const url = `https://itunes.apple.com/search?term=${query}&entity=song&limit=5`;

    https.get(url, { timeout: 8000 }, (res) => {
      let data = '';

      res.on('data', chunk => data += chunk);
      res.on('end', () => {
        try {
          const json = JSON.parse(data);
          if (json.results && json.results.length > 0) {
            // Get the best match - prefer exact artist match
            const artistLower = artist.toLowerCase();
            let best = json.results.find(r =>
              r.artistName && r.artistName.toLowerCase().includes(artistLower)
            ) || json.results[0];

            if (best.artworkUrl100) {
              // Get higher resolution (600x600)
              const artUrl = best.artworkUrl100
                .replace('100x100', '600x600')
                .replace('100x100bb', '600x600bb');
              resolve({
                url: artUrl,
                source: 'itunes',
                resultArtist: best.artistName || '',
                resultTitle: best.trackName || '',
                resultAlbum: best.collectionName || ''
              });
              return;
            }
          }
          resolve(null);
        } catch (e) {
          resolve(null);
        }
      });
    }).on('error', () => resolve(null))
      .on('timeout', function() { this.destroy(); resolve(null); });
  });
}

// Search Deezer API as backup
function searchDeezer(artist, title) {
  return new Promise((resolve) => {
    const query = encodeURIComponent(`artist:"${artist}" track:"${title}"`);
    const url = `https://api.deezer.com/search?q=${query}&limit=1`;

    https.get(url, { timeout: 8000 }, (res) => {
      let data = '';

      res.on('data', chunk => data += chunk);
      res.on('end', () => {
        try {
          const json = JSON.parse(data);
          if (json.data && json.data.length > 0 && json.data[0].album) {
            const result = json.data[0];
            resolve({
              url: result.album.cover_big || result.album.cover_medium,
              source: 'deezer',
              resultArtist: result.artist?.name || '',
              resultTitle: result.title || '',
              resultAlbum: result.album?.title || ''
            });
            return;
          }
          resolve(null);
        } catch (e) {
          resolve(null);
        }
      });
    }).on('error', () => resolve(null))
      .on('timeout', function() { this.destroy(); resolve(null); });
  });
}

// Search MusicBrainz + Cover Art Archive (free, open database)
function searchMusicBrainz(artist, title) {
  return new Promise((resolve) => {
    // MusicBrainz requires a User-Agent header
    const query = encodeURIComponent(`artist:"${artist}" AND recording:"${title}"`);
    const url = `https://musicbrainz.org/ws/2/recording?query=${query}&fmt=json&limit=5`;

    const options = {
      timeout: 8000,
      headers: {
        'User-Agent': 'MakerRadioPlayer/1.0 (https://makerradio.org)'
      }
    };

    https.get(url, options, (res) => {
      let data = '';

      res.on('data', chunk => data += chunk);
      res.on('end', () => {
        try {
          const json = JSON.parse(data);
          if (json.recordings && json.recordings.length > 0) {
            // Find recording with a release that has cover art
            for (const recording of json.recordings) {
              const artistName = recording['artist-credit']?.[0]?.name || '';
              const trackTitle = recording.title || '';

              // Check releases for this recording
              if (recording.releases && recording.releases.length > 0) {
                // Prefer releases with cover art status
                const release = recording.releases.find(r => r['cover-art-archive']?.front) || recording.releases[0];

                if (release && release.id) {
                  // Get cover art from Cover Art Archive
                  const coverUrl = `https://coverartarchive.org/release/${release.id}/front-500`;

                  resolve({
                    url: coverUrl,
                    source: 'musicbrainz',
                    resultArtist: artistName,
                    resultTitle: trackTitle,
                    resultAlbum: release.title || '',
                    mbid: release.id
                  });
                  return;
                }
              }
            }
          }
          resolve(null);
        } catch (e) {
          resolve(null);
        }
      });
    }).on('error', () => resolve(null))
      .on('timeout', function() { this.destroy(); resolve(null); });
  });
}

// Artwork metadata storage
const artworkMeta = new Map();
const ARTWORK_META_FILE = path.join(__dirname, 'artwork-meta.json');

// Load existing metadata
function loadArtworkMeta() {
  try {
    if (fs.existsSync(ARTWORK_META_FILE)) {
      const data = JSON.parse(fs.readFileSync(ARTWORK_META_FILE, 'utf8'));
      for (const [k, v] of Object.entries(data)) {
        artworkMeta.set(k, v);
      }
      console.log(`📂 Loaded metadata for ${artworkMeta.size} artworks`);
    }
  } catch (e) {
    console.log('⚠️ Could not load artwork metadata');
  }
}

function saveArtworkMeta() {
  try {
    const obj = Object.fromEntries(artworkMeta);
    fs.writeFileSync(ARTWORK_META_FILE, JSON.stringify(obj, null, 2));
  } catch (e) {
    console.log('⚠️ Could not save artwork metadata');
  }
}

// Fetch artist image (for fallback when song art confidence is low)
async function fetchArtistImage(artistName) {
  if (!artistName) return null;

  // Clean artist name for better search - take first part before separators
  const cleanName = artistName
    .replace(/^Official\s+/i, '')
    .split(/\s*[-&]\s*/)[0]           // "Debajito - Topic" -> "Debajito"
    .replace(/\s*feat\.?\s*.+$/i, '') // Remove feat.
    .trim();

  // Also try the full name as backup
  const searchNames = [cleanName];
  if (cleanName !== artistName.trim()) {
    searchNames.push(artistName.trim());
  }

  console.log(`🎤 Searching for artist image: "${cleanName}"`);

  // Try iTunes first (search for artist's albums, get artwork)
  for (const searchName of searchNames) {
    try {
      const itunesUrl = `https://itunes.apple.com/search?term=${encodeURIComponent(searchName)}&entity=album&limit=5`;
      const itunesResponse = await new Promise((resolve) => {
        https.get(itunesUrl, { timeout: 8000 }, (res) => {
          let data = '';
          res.on('data', chunk => data += chunk);
          res.on('end', () => {
            try {
              resolve(JSON.parse(data));
            } catch (e) {
              resolve(null);
            }
          });
        }).on('error', () => resolve(null)).on('timeout', function() { this.destroy(); resolve(null); });
      });

      if (itunesResponse?.results?.length > 0) {
        // Find album matching the artist name, or just use first result
        const searchLower = searchName.toLowerCase();
        const artistMatch = itunesResponse.results.find(r =>
          r.artistName?.toLowerCase().includes(searchLower) ||
          searchLower.includes(r.artistName?.toLowerCase() || '')
        ) || itunesResponse.results[0]; // Use first result if no exact match

        if (artistMatch?.artworkUrl100) {
          const artUrl = artistMatch.artworkUrl100.replace('100x100', '600x600');
          console.log(`   Found artist album art from iTunes: "${artistMatch.artistName}"`);
          return { url: artUrl, source: 'itunes-artist' };
        }
      }
    } catch (e) {}
  }

  // Try Wikipedia
  const wikiVariations = [cleanName, `${cleanName} (musician)`, `${cleanName} (band)`];
  for (const searchTerm of wikiVariations) {
    try {
      const wikiUrl = `https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(searchTerm.replace(/ /g, '_'))}`;
      const wikiResponse = await new Promise((resolve) => {
        https.get(wikiUrl, { timeout: 5000, headers: { 'User-Agent': 'MakerRadio/1.0' } }, (res) => {
          let data = '';
          res.on('data', chunk => data += chunk);
          res.on('end', () => {
            try {
              resolve(JSON.parse(data));
            } catch (e) {
              resolve(null);
            }
          });
        }).on('error', () => resolve(null)).on('timeout', function() { this.destroy(); resolve(null); });
      });

      if (wikiResponse?.thumbnail?.source && wikiResponse.type !== 'disambiguation') {
        const artUrl = wikiResponse.thumbnail.source.replace(/\/\d+px-/, '/600px-');
        console.log(`   Found artist image from Wikipedia: "${searchTerm}"`);
        return { url: artUrl, source: 'wikipedia' };
      }
    } catch (e) {}
  }

  // Try Deezer artist search
  try {
    const deezerUrl = `https://api.deezer.com/search/artist?q=${encodeURIComponent(cleanName)}&limit=1`;
    const deezerResponse = await new Promise((resolve) => {
      https.get(deezerUrl, { timeout: 8000 }, (res) => {
        let data = '';
        res.on('data', chunk => data += chunk);
        res.on('end', () => {
          try {
            resolve(JSON.parse(data));
          } catch (e) {
            resolve(null);
          }
        });
      }).on('error', () => resolve(null)).on('timeout', function() { this.destroy(); resolve(null); });
    });

    if (deezerResponse?.data?.[0]?.picture_xl) {
      console.log(`   Found artist image from Deezer: "${deezerResponse.data[0].name}"`);
      return { url: deezerResponse.data[0].picture_xl, source: 'deezer-artist' };
    }
  } catch (e) {}

  // Try YouTube (get video thumbnail as artist image)
  try {
    const ytResult = await youtubeSearch.GetListByKeyword(`${cleanName} official`, false, 1, [{ type: 'video' }]);
    if (ytResult?.items?.[0]?.id) {
      const videoId = ytResult.items[0].id;
      const thumbUrl = `https://img.youtube.com/vi/${videoId}/hqdefault.jpg`;
      console.log(`   Found artist image from YouTube: "${ytResult.items[0].title}"`);
      return { url: thumbUrl, source: 'youtube' };
    }
  } catch (e) {}

  // Try Bandcamp artist search
  try {
    const bcUrl = `https://bandcamp.com/search?q=${encodeURIComponent(cleanName)}&item_type=b`;
    const bcResponse = await new Promise((resolve) => {
      https.get(bcUrl, {
        timeout: 8000,
        headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' }
      }, (res) => {
        let data = '';
        res.on('data', chunk => data += chunk);
        res.on('end', () => resolve(data));
      }).on('error', () => resolve(null)).on('timeout', function() { this.destroy(); resolve(null); });
    });

    if (bcResponse) {
      const imgMatch = bcResponse.match(/<div class="art">\s*<img[^>]*src="([^"]+)"/);
      if (imgMatch?.[1]) {
        const artUrl = imgMatch[1].replace(/_\d+\./, '_16.'); // Get larger image
        console.log(`   Found artist image from Bandcamp`);
        return { url: artUrl, source: 'bandcamp' };
      }
    }
  } catch (e) {}

  // Try Last.fm
  try {
    const lastfmUrl = `https://www.last.fm/music/${encodeURIComponent(cleanName)}/+images`;
    const lastfmResponse = await new Promise((resolve) => {
      https.get(lastfmUrl, {
        timeout: 8000,
        headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' }
      }, (res) => {
        let data = '';
        res.on('data', chunk => data += chunk);
        res.on('end', () => resolve(data));
      }).on('error', () => resolve(null)).on('timeout', function() { this.destroy(); resolve(null); });
    });

    if (lastfmResponse) {
      // Look for og:image meta tag
      const ogMatch = lastfmResponse.match(/<meta[^>]*property="og:image"[^>]*content="([^"]+)"/);
      if (ogMatch?.[1] && !ogMatch[1].includes('default_album')) {
        console.log(`   Found artist image from Last.fm`);
        return { url: ogMatch[1], source: 'lastfm' };
      }
    }
  } catch (e) {}

  console.log(`   No artist image found for: "${cleanName}"`);
  return null;
}

// Main function to fetch and cache album art
async function fetchAndCacheArtwork(songId, artist, title, originalTitle = null, options = {}) {
  if (!songId) return { url: null, confidence: 0 };

  const artPath = getArtworkPath(songId);
  const { artistExtractedFromTitle = false, isNonMusic = false, nonMusicType = null } = options;

  // For non-music tracks (underwriting, announcements, etc.), use station logo
  if (isNonMusic) {
    console.log(`📢 Non-music track (${nonMusicType}) - using station logo`);
    return {
      url: '/logo',
      confidence: 100,
      meta: {
        confidence: 100,
        source: 'station-logo',
        isNonMusic: true,
        nonMusicType: nonMusicType,
        searchArtist: artist,
        searchTitle: title
      }
    };
  }

  // Return cached if exists
  if (artworkExists(songId)) {
    const meta = artworkMeta.get(String(songId)) || { confidence: 100, manual: true };
    return { url: `/artwork/${songId}`, confidence: meta.confidence, meta };
  }

  // Clean up artist/title for better search results
  const cleaned = parseTrackInfo(artist, title);
  console.log(`🔍 Searching artwork for: "${cleaned.artist}" - "${cleaned.title}"`);

  // Special handling for "What Is Art" and other local artists - use YouTube thumbnail
  const localArtist = findArtist(cleaned.artist);
  const isWhatIsArt = cleaned.artist?.toLowerCase() === 'what is art';
  const isLocalArtist = localArtist?.local === true;

  // Also search YouTube when artist was extracted from title
  const shouldSearchYouTube = isWhatIsArt || isLocalArtist || artistExtractedFromTitle;

  // For "What Is Art" tracks - directly get YouTube thumbnail
  if (isWhatIsArt) {
    console.log(`🎨 What Is Art track - getting YouTube thumbnail`);
    try {
      // Simple search: What Is Art + title + artist
      const searchQuery = originalTitle || `What Is Art ${cleaned.title} ${cleaned.artist}`;
      console.log(`🔎 Searching: "${searchQuery}"`);

      const ytResult = await youtubeSearch.GetListByKeyword(searchQuery, false, 5, [{ type: 'video' }]);
      const items = ytResult?.items || [];

      // Find first video with "what is art" in title
      const video = items.find(v => (v.title || '').toLowerCase().includes('what is art'));

      if (video) {
        // Use maxresdefault for highest quality, fall back to hqdefault
        const thumbUrl = `https://img.youtube.com/vi/${video.id}/maxresdefault.jpg`;
        const fallbackUrl = `https://img.youtube.com/vi/${video.id}/hqdefault.jpg`;

        try {
          await downloadImage(thumbUrl, artPath);
        } catch (e) {
          // maxresdefault may not exist for all videos, use hqdefault
          await downloadImage(fallbackUrl, artPath);
        }

        const meta = {
          confidence: 95,
          source: 'youtube-whatisart',
          searchArtist: cleaned.artist,
          searchTitle: cleaned.title,
          resultArtist: cleaned.artist,
          resultTitle: video.title,
          youtubeId: video.id,
          youtubeUrl: `https://www.youtube.com/watch?v=${video.id}`,
          cachedAt: new Date().toISOString(),
          manual: false
        };
        artworkMeta.set(String(songId), meta);
        saveArtworkMeta();

        console.log(`✅ Got What Is Art thumbnail: "${video.title}"`);
        return { url: `/artwork/${songId}`, confidence: 95, meta };
      }
    } catch (e) {
      console.log(`⚠️ What Is Art YouTube search failed: ${e.message}`);
    }
  }

  // For other local artists - search Maker Radio YouTube
  if (isLocalArtist && !isWhatIsArt) {
    console.log(`🎸 Local artist detected: "${cleaned.artist}" - searching Maker Radio YouTube`);
    try {
      const searchQuery = `${cleaned.artist} ${cleaned.title} Maker Radio`;
      const ytResult = await youtubeSearch.GetListByKeyword(searchQuery, false, 5, [{ type: 'video' }]);
      const items = ytResult?.items || [];

      // Find video from Maker Radio or with artist name
      const video = items.find(v => {
        const titleLower = (v.title || '').toLowerCase();
        const channelLower = (v.channel?.name || '').toLowerCase();
        return channelLower.includes('maker radio') || titleLower.includes(cleaned.artist.toLowerCase());
      });

      if (video) {
        const thumbUrl = `https://img.youtube.com/vi/${video.id}/hqdefault.jpg`;
        await downloadImage(thumbUrl, artPath);

        const meta = {
          confidence: 85,
          source: 'youtube-makerradio',
          searchArtist: cleaned.artist,
          searchTitle: cleaned.title,
          resultArtist: cleaned.artist,
          resultTitle: video.title,
          youtubeId: video.id,
          youtubeUrl: `https://www.youtube.com/watch?v=${video.id}`,
          cachedAt: new Date().toISOString(),
          manual: false,
          localArtist: true
        };
        artworkMeta.set(String(songId), meta);
        saveArtworkMeta();

        console.log(`✅ Got local artist thumbnail: "${video.title}"`);
        return { url: `/artwork/${songId}`, confidence: 85, meta };
      }
    } catch (e) {
      console.log(`⚠️ Local artist YouTube search failed: ${e.message}`);
    }
  }

  let result = null;
  let titleOnlySearch = false;

  // Strategy 1: MusicBrainz + Cover Art Archive (free, open database)
  console.log(`🔍 MusicBrainz search: "${cleaned.artist}" - "${cleaned.title}"`);
  result = await searchMusicBrainz(cleaned.artist, cleaned.title);
  if (result) {
    console.log(`   ✓ MusicBrainz found: "${result.resultArtist}" - "${result.resultTitle}"`);
  }

  // Strategy 2: iTunes with artist + title
  if (!result) {
    result = await searchItunes(cleaned.artist, cleaned.title);
  }

  // Strategy 3: iTunes with artist + "chico" (for local artists)
  if (!result && cleaned.artist) {
    result = await searchItunes(cleaned.artist, 'chico');
    if (result) titleOnlySearch = true; // Lower confidence
  }

  // Strategy 5: iTunes with just title
  if (!result && cleaned.title) {
    result = await searchItunes('', cleaned.title);
    titleOnlySearch = true;
  }

  // Strategy 6: Deezer as backup
  if (!result) {
    result = await searchDeezer(cleaned.artist, cleaned.title);
  }

  if (result && result.url) {
    // Calculate confidence
    const confidence = calculateConfidence(
      cleaned.artist,
      cleaned.title,
      result.resultArtist,
      result.resultTitle,
      result.source,
      titleOnlySearch
    );

    const label = getConfidenceLabel(confidence);
    console.log(`   Found: "${result.resultArtist}" - "${result.resultTitle}" (${result.source})`);
    console.log(`   Confidence: ${confidence}% ${label}`);

    // If confidence is not high, try to get artist image instead (use "info method")
    // This uses the same album-search approach that works well for artist-info panel
    if (confidence < 60) {
      console.log(`⚠️ Confidence not high enough (${confidence}%), trying artist album search...`);
      const artistImage = await fetchArtistImage(cleaned.artist);
      if (artistImage) {
        try {
          await downloadImage(artistImage.url, artPath);
          const meta = {
            confidence: 50, // Artist image is a reasonable fallback
            source: artistImage.source,
            searchArtist: cleaned.artist,
            searchTitle: cleaned.title,
            resultArtist: cleaned.artist,
            resultTitle: null,
            resultAlbum: null,
            cachedAt: new Date().toISOString(),
            manual: false,
            artistFallback: true
          };
          artworkMeta.set(String(songId), meta);
          saveArtworkMeta();
          console.log(`✅ Cached ARTIST image for song ${songId} (${artistImage.source})`);
          return { url: `/artwork/${songId}`, confidence: 50, meta };
        } catch (err) {
          console.log(`❌ Failed to download artist image: ${err.message}`);
        }
      }
      return { url: null, confidence: 0 };
    }

    try {
      await downloadImage(result.url, artPath);

      // Store metadata
      const meta = {
        confidence,
        source: result.source,
        searchArtist: cleaned.artist,
        searchTitle: cleaned.title,
        resultArtist: result.resultArtist,
        resultTitle: result.resultTitle,
        resultAlbum: result.resultAlbum,
        cachedAt: new Date().toISOString(),
        manual: false
      };
      artworkMeta.set(String(songId), meta);
      saveArtworkMeta();

      console.log(`✅ Cached artwork for song ${songId} (${confidence}% confidence)`);
      return { url: `/artwork/${songId}`, confidence, meta };
    } catch (err) {
      console.log(`❌ Failed to download artwork: ${err.message}`);
    }
  } else {
    console.log(`⚠️ No artwork found for: "${cleaned.artist}" - "${cleaned.title}"`);
  }

  return { url: null, confidence: 0 };
}

// Load metadata on startup
loadArtworkMeta();

// ============================================
// LISTENER TRACKING
// ============================================
const listeners = new Map();

function getClientIP(req) {
  return req.headers['x-forwarded-for']?.split(',')[0]?.trim()
    || req.headers['x-real-ip']
    || req.socket.remoteAddress?.replace('::ffff:', '');
}

function addListener(ws, req) {
  const ip = getClientIP(req);
  const geo = geoip.lookup(ip) || {};

  const listener = {
    ip,
    connectedAt: new Date(),
    city: geo.city || 'Unknown',
    region: geo.region || '',
    country: geo.country || 'Unknown',
    ll: geo.ll || null,
    userAgent: req.headers['user-agent'] || 'Unknown'
  };

  listeners.set(ws, listener);
  console.log(`🎧 Listener connected: ${listener.city}, ${listener.country} (${ip}) - Total: ${listeners.size}`);
  return listener;
}

function removeListener(ws) {
  const listener = listeners.get(ws);
  if (listener) {
    console.log(`👋 Listener disconnected: ${listener.city}, ${listener.country} - Total: ${listeners.size - 1}`);
    listeners.delete(ws);
  }
}

// ============================================
// NOW PLAYING STATE
// ============================================
let currentSong = null;

async function fetchNowPlaying() {
  return new Promise((resolve) => {
    const url = `${API_BASE}/nowplaying`;
    const client = url.startsWith('https') ? https : http;

    const req = client.get(url, { timeout: 5000 }, (res) => {
      let data = '';

      res.on('data', chunk => data += chunk);
      res.on('end', () => {
        try {
          const json = JSON.parse(data);
          resolve(json.nowPlaying || null);
        } catch (error) {
          console.error('Error parsing API response:', error.message);
          resolve(null);
        }
      });
    });

    req.on('error', (error) => {
      console.error('Error fetching now playing:', error.message);
      resolve(null);
    });

    req.on('timeout', () => {
      req.destroy();
      console.error('API request timed out');
      resolve(null);
    });
  });
}

function songChanged(newSong, oldSong) {
  if (!newSong && !oldSong) return false;
  if (!newSong || !oldSong) return true;
  return newSong.song_id !== oldSong.song_id
    || new Date(newSong.date_played).getTime() !== new Date(oldSong.date_played).getTime();
}

function broadcast(data) {
  const message = JSON.stringify(data);
  let sent = 0;

  for (const [ws] of listeners) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(message);
      sent++;
    }
  }

  return sent;
}

// ============================================
// HTTP SERVER
// ============================================
const server = http.createServer(async (req, res) => {
  // CORS headers
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  // Serve cached artwork
  const artworkMatch = req.url.match(/^\/artwork\/(\d+)(\.jpg)?$/);
  if (artworkMatch) {
    const songId = artworkMatch[1];
    const artPath = getArtworkPath(songId);

    if (fs.existsSync(artPath)) {
      try {
        const imageData = fs.readFileSync(artPath);
        res.setHeader('Content-Type', 'image/jpeg');
        res.setHeader('Cache-Control', 'public, max-age=604800'); // Cache 7 days
        res.writeHead(200);
        res.end(imageData);
        return;
      } catch (err) {
        // Fall through to 404
      }
    }

    res.writeHead(404);
    res.end(JSON.stringify({ error: 'Artwork not found' }));
    return;
  }

  // Serve sponsor logos for underwriting spots
  const sponsorMatch = req.url.match(/^\/sponsor-logo\/(.+)$/);
  if (sponsorMatch) {
    const sponsorName = decodeURIComponent(sponsorMatch[1]);
    const LOGOS_DIR = '/var/www/underwriting-crm/app/public/logos';

    // Normalize name to filename format (lowercase, spaces/special chars to hyphens)
    const normalized = sponsorName.toLowerCase()
      .replace(/[^a-z0-9]+/g, '-')
      .replace(/^-+|-+$/g, '');

    // Try to find matching logo file
    try {
      const files = fs.readdirSync(LOGOS_DIR);
      const logoFile = files.find(f => {
        const baseName = f.replace(/\.(png|jpg|jpeg|gif|svg|webp)$/i, '').toLowerCase();
        return baseName === normalized || baseName.includes(normalized) || normalized.includes(baseName);
      });

      if (logoFile) {
        const logoPath = path.join(LOGOS_DIR, logoFile);
        const imageData = fs.readFileSync(logoPath);
        const ext = logoFile.split('.').pop().toLowerCase();
        const mimeTypes = { png: 'image/png', jpg: 'image/jpeg', jpeg: 'image/jpeg', gif: 'image/gif', svg: 'image/svg+xml', webp: 'image/webp' };
        res.setHeader('Content-Type', mimeTypes[ext] || 'image/png');
        res.setHeader('Cache-Control', 'public, max-age=604800');
        res.writeHead(200);
        res.end(imageData);
        return;
      }
    } catch (err) {
      console.log(`Sponsor logo not found for: ${sponsorName}`);
    }

    res.writeHead(404);
    res.end(JSON.stringify({ error: 'Sponsor logo not found' }));
    return;
  }

  res.setHeader('Content-Type', 'application/json');

  if (req.url === '/stats' || req.url === '/stats/') {
    const byCountry = {};
    const byCity = {};

    for (const [, listener] of listeners) {
      byCountry[listener.country] = (byCountry[listener.country] || 0) + 1;
      const cityKey = `${listener.city}, ${listener.country}`;
      byCity[cityKey] = (byCity[cityKey] || 0) + 1;
    }

    res.writeHead(200);
    res.end(JSON.stringify({
      listeners: listeners.size,
      nowPlaying: currentSong,
      byCountry,
      byCity,
      uptime: process.uptime()
    }, null, 2));
    return;
  }

  if (req.url === '/listeners' || req.url === '/listeners/') {
    const list = [];
    for (const [, listener] of listeners) {
      list.push({
        city: listener.city,
        region: listener.region,
        country: listener.country,
        connectedAt: listener.connectedAt,
        ip: listener.ip?.replace(/\.\d+$/, '.xxx') || 'unknown'
      });
    }

    res.writeHead(200);
    res.end(JSON.stringify({ count: list.length, listeners: list }, null, 2));
    return;
  }

  if (req.url === '/health' || req.url === '/health/') {
    res.writeHead(200);
    res.end(JSON.stringify({ status: 'ok', listeners: listeners.size }));
    return;
  }

  // History with artwork - GET /history?limit=10
  if (req.url.startsWith('/history') || req.url === '/history') {
    const urlParams = new URL(req.url, `http://localhost:${WS_PORT}`);
    const limit = urlParams.searchParams.get('limit') || '10';

    // Proxy to the RadioDJ API
    https.get(`${API_BASE}/history?limit=${limit}`, (apiRes) => {
      let data = '';
      apiRes.on('data', chunk => data += chunk);
      apiRes.on('end', () => {
        try {
          const historyData = JSON.parse(data);
          // Add artwork URLs from cache
          if (historyData.history && Array.isArray(historyData.history)) {
            historyData.history = historyData.history.map(track => ({
              ...track,
              artwork_url: artworkCache[track.song_id] || null
            }));
          }
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(historyData));
        } catch (e) {
          res.writeHead(500);
          res.end(JSON.stringify({ error: 'Failed to parse history' }));
        }
      });
    }).on('error', (e) => {
      res.writeHead(500);
      res.end(JSON.stringify({ error: 'Failed to fetch history' }));
    });
    return;
  }

  // Artist lookup - GET /artist?name=Artist%20Name
  if (req.url.startsWith('/artist?') || req.url.startsWith('/artist/?')) {
    const urlParams = new URL(req.url, `http://localhost:${WS_PORT}`);
    const artistName = urlParams.searchParams.get('name');

    if (!artistName) {
      res.writeHead(400);
      res.end(JSON.stringify({ error: 'Missing artist name parameter' }));
      return;
    }

    const artist = findArtist(artistName);
    if (artist) {
      res.writeHead(200);
      res.end(JSON.stringify({ found: true, artist }));
    } else {
      // Return generic search links for unknown artists
      const searchName = encodeURIComponent(artistName);
      res.writeHead(200);
      res.end(JSON.stringify({
        found: false,
        artist: {
          name: artistName,
          local: false,
          links: {
            spotify: `https://open.spotify.com/search/${searchName}`,
            bandcamp: `https://bandcamp.com/search?q=${searchName}`,
            youtube: `https://www.youtube.com/results?search_query=${searchName}`,
            google: `https://www.google.com/search?q=${searchName}+music`
          }
        }
      }));
    }
    return;
  }

  // Artist info - GET /artist-info?name=Artist%20Name&genre=What%20Is%20Art
  // Returns profile image, bio, discography, YouTube
  if (req.url.startsWith('/artist-info?') || req.url.startsWith('/artist-info/?')) {
    const urlParams = new URL(req.url, `http://localhost:${WS_PORT}`);
    const artistName = urlParams.searchParams.get('name');
    const songTitle = urlParams.searchParams.get('song') || '';
    const genre = urlParams.searchParams.get('genre') || '';
    const fromTitle = urlParams.searchParams.get('fromTitle') === 'true'; // Artist was extracted from title

    if (!artistName) {
      res.writeHead(400);
      res.end(JSON.stringify({ error: 'Missing artist name' }));
      return;
    }

    // If artist was extracted from title, verify it via search
    let artistVerification = null;
    if (fromTitle && songTitle) {
      artistVerification = await verifyArtistViaSearch(songTitle, artistName);
    }

    // Check if this is a "What Is Art" track - use YouTube as source
    const isWhatIsArt = genre.toLowerCase().includes('what is art') ||
                        artistName.toLowerCase() === 'what is art' ||
                        songTitle.toLowerCase().includes('what is art');

    if (isWhatIsArt) {
      console.log(`🎨 What Is Art track detected - fetching from YouTube`);

      const artistInfo = {
        name: artistName,
        image: null,
        bio: null,
        albums: [],
        youtube: null,
        isWhatIsArt: true
      };

      try {
        // Search for the video on Maker Radio channel
        // Use multiple search strategies to find the right What Is Art video
        const searchQueries = [
          `What Is Art ${songTitle} Maker Radio`,
          `What Is Art ${artistName} Maker Radio`,
          `${artistName} ${songTitle} Maker Radio`,
          `What Is Art ${artistName}`
        ];

        let foundVideo = null;

        for (const searchQuery of searchQueries) {
          if (foundVideo) break;

          console.log(`🔎 Searching YouTube: "${searchQuery}"`);
          const ytResult = await youtubeSearch.GetListByKeyword(searchQuery, false, 5, [{ type: 'video' }]);
          const items = ytResult?.items || [];

          // Find a video from Maker Radio channel or with "What Is Art" in title
          for (const video of items) {
            const titleLower = (video.title || '').toLowerCase();
            const channelLower = (video.channel?.name || '').toLowerCase();

            // Prioritize videos from Maker Radio channel or with What Is Art in title
            if (channelLower.includes('maker radio') ||
                titleLower.includes('maker radio') ||
                titleLower.includes('what is art')) {
              foundVideo = video;
              break;
            }
          }
        }

        if (foundVideo) {
          const video = foundVideo;
          console.log(`✅ Found What Is Art video: "${video.title}" (${video.id})`);

          // Set image from YouTube thumbnail
          artistInfo.image = `https://img.youtube.com/vi/${video.id}/hqdefault.jpg`;
          artistInfo.youtube = {
            url: `https://www.youtube.com/watch?v=${video.id}`,
            title: video.title,
            thumbnail: `https://img.youtube.com/vi/${video.id}/hqdefault.jpg`,
            videoId: video.id
          };

          // Fetch description by scraping YouTube page (more reliable than API)
          try {
            const description = await fetchYouTubeDescription(video.id);
            if (description) {
              artistInfo.bio = description;
              console.log(`📝 Got video description: ${description.substring(0, 100)}...`);
            } else {
              artistInfo.bio = `Watch this performance on Maker Radio's YouTube channel.`;
            }
          } catch (e) {
            console.log(`⚠️ Failed to fetch description: ${e.message}`);
            artistInfo.bio = `Watch this performance on Maker Radio's YouTube channel.`;
          }
        }

        // Also search for other videos by the featured artist (if different from "What Is Art")
        if (artistName.toLowerCase() !== 'what is art') {
          try {
            const artistYtResult = await youtubeSearch.GetListByKeyword(artistName, false, 3, [{ type: 'video' }]);
            const artistVideos = (artistYtResult?.items || []).slice(0, 3).map(v => ({
              url: `https://www.youtube.com/watch?v=${v.id}`,
              title: v.title,
              thumbnail: `https://img.youtube.com/vi/${v.id}/mqdefault.jpg`,
              videoId: v.id
            }));
            if (artistVideos.length > 0) {
              artistInfo.relatedVideos = artistVideos;
            }
          } catch (e) {}
        }

      } catch (e) {
        console.log(`⚠️ What Is Art YouTube search failed: ${e.message}`);
      }

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(artistInfo));
      return;
    }

    // Clean artist name for better search results
    // Remove "Official" prefix, split collabs (take first artist)
    let cleanArtistName = artistName
      .replace(/^Official\s+/i, '')  // "Official Opiuo" -> "Opiuo"
      .replace(/\s*&\s*.+$/, '')      // "Opiuo & Vorso" -> "Opiuo"
      .replace(/\s*feat\.?\s*.+$/i, '') // "Artist feat. Other" -> "Artist"
      .trim();

    const artistInfo = {
      name: artistName,  // Keep original for display
      image: null,
      bio: null,
      albums: [],
      youtube: null
    };

    // Check if this is a generic/ambiguous name that needs discovery
    const isGenericName = isGenericArtistName(cleanArtistName);
    const disambigContext = getDisambiguationContext(cleanArtistName, songTitle, genre);

    // ============================================================
    // PHASE 1: ARTIST DISCOVERY (for generic names only)
    // Find the correct artist name BEFORE doing full searches
    // ============================================================
    let verifiedArtistName = cleanArtistName;  // Will be updated if we find a better match

    // Helper functions used throughout
    const fetchItunes = (query, entity = 'album') => new Promise((res) => {
      const url = `https://itunes.apple.com/search?term=${encodeURIComponent(query)}&entity=${entity}&limit=15`;
      https.get(url, { timeout: 8000 }, (apiRes) => {
        let data = '';
        apiRes.on('data', chunk => data += chunk);
        apiRes.on('end', () => {
          try { res(JSON.parse(data)); } catch (e) { res(null); }
        });
      }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
    });

    const fetchLastfmBio = async (artistQuery) => {
      const url = `https://ws.audioscrobbler.com/2.0/?method=artist.getinfo&artist=${encodeURIComponent(artistQuery)}&api_key=b25b959554ed76058ac220b7b2e0a026&format=json`;
      return new Promise((res) => {
        https.get(url, { timeout: 5000 }, (apiRes) => {
          let data = '';
          apiRes.on('data', chunk => data += chunk);
          apiRes.on('end', () => {
            try { res(JSON.parse(data)); } catch (e) { res(null); }
          });
        }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
      });
    };

    const filterByArtist = (results, artistQuery) => {
      if (!results?.results) return [];
      const queryLower = artistQuery.toLowerCase();
      return results.results.filter(album => {
        const albumArtist = (album.artistName || '').toLowerCase();
        return albumArtist === queryLower ||
               albumArtist.includes(queryLower) ||
               queryLower.includes(albumArtist) ||
               albumArtist === 'the ' + queryLower ||
               albumArtist.replace(/^the\s+/i, '') === queryLower;
      });
    };

    // For generic names, run discovery FIRST to find the real artist name
    if (isGenericName && songTitle) {
      console.log(`🔎 DISCOVERY PHASE: Generic name "${cleanArtistName}" - searching for correct artist...`);

      // Discovery attempt 1: iTunes combined search (like Google does)
      const combinedQuery = `${cleanArtistName} ${songTitle}`;
      console.log(`   🔍 iTunes discovery: "${combinedQuery}"`);
      const itunesResults = await fetchItunes(combinedQuery);

      // Look for an artist name that matches our search AND the track title
      if (itunesResults?.results) {
        for (const item of itunesResults.results) {
          const itemArtist = (item.artistName || '').toLowerCase();
          const itemTrack = (item.trackName || item.collectionName || '').toLowerCase();
          const searchLower = cleanArtistName.toLowerCase();
          const titleLower = songTitle.toLowerCase();

          // Check if this result matches both artist AND track
          const artistMatch = itemArtist.includes(searchLower) || searchLower.includes(itemArtist.replace(/^the\s+/i, ''));
          const trackMatch = itemTrack.includes(titleLower.split(' ')[0]) || titleLower.includes(itemTrack.split(' ')[0]);

          if (artistMatch && item.artistName && item.artistName.toLowerCase() !== searchLower) {
            verifiedArtistName = item.artistName;
            console.log(`   ✅ iTunes discovered correct name: "${verifiedArtistName}"`);
            break;
          }
        }
      }

      // Discovery attempt 2: Last.fm "The X" search for single-word names
      const singleWord = !cleanArtistName.includes(' ');
      if (singleWord && verifiedArtistName === cleanArtistName) {
        const theArtist = 'The ' + cleanArtistName;
        console.log(`   🔍 Last.fm discovery: "${theArtist}"`);
        const theResult = await fetchLastfmBio(theArtist);

        if (theResult?.artist?.bio?.summary) {
          let bio = theResult.artist.bio.summary
            .replace(/<a[^>]*>.*?<\/a>/gi, '')
            .replace(/<[^>]+>/g, '')
            .trim();

          // Check if this bio matches the genre/style of our track
          if (bio.length > 50 && isLikelyEnglish(bio)) {
            const mentionsGenre = /\b(dub|reggae|hip.?hop|jazz|soul|funk|groove|producer|brooklyn|electronic|beats)\b/i.test(bio);
            const mentionsRock = /\b(rock|metal|punk|hard rock|heavy metal|casablanca|kiss bassist|band formed in \d{4})\b/i.test(bio);

            // If bio mentions relevant genre and NOT rock, this is likely correct
            if (mentionsGenre && !mentionsRock) {
              verifiedArtistName = theResult.artist.name || theArtist;
              artistInfo.bio = bio.substring(0, 500) + (bio.length > 500 ? '...' : '');
              artistInfo.bioSource = 'lastfm-discovery';
              console.log(`   ✅ Last.fm discovered correct name: "${verifiedArtistName}"`);
            }
          }
        }
      }

      // Log the result of discovery
      if (verifiedArtistName !== cleanArtistName) {
        console.log(`🎯 VERIFIED ARTIST: "${verifiedArtistName}" (was: "${cleanArtistName}")`);
        artistInfo.name = verifiedArtistName;
        artistInfo.verifiedName = true;
      } else {
        console.log(`⚠️ Could not verify artist name, using original: "${cleanArtistName}"`);
      }
    }

    // ============================================================
    // PHASE 2: FULL FETCH (using verified name)
    // Now fetch all data using the discovered/verified artist name
    // ============================================================
    const searchName = verifiedArtistName;  // Use verified name for all searches
    const fetchPromises = [];

    // 1. Fetch artist image and albums from iTunes (using verified name)
    fetchPromises.push(new Promise(async (resolve) => {
      let artistAlbums = [];

      // Search with verified name + song title
      if (songTitle) {
        const combinedQuery = `${searchName} ${songTitle}`;
        console.log(`🔍 iTunes albums: "${combinedQuery}"`);
        const combinedResults = await fetchItunes(combinedQuery);
        artistAlbums = filterByArtist(combinedResults, searchName);
      }

      // Fall back to just artist name
      if (artistAlbums.length === 0) {
        console.log(`🔍 iTunes albums (name only): "${searchName}"`);
        const artistResults = await fetchItunes(searchName);
        artistAlbums = filterByArtist(artistResults, searchName);
      }

      if (artistAlbums.length > 0) {
        const seen = new Set();
        artistInfo.albums = artistAlbums
          .filter(album => {
            const key = album.collectionName?.toLowerCase();
            if (seen.has(key)) return false;
            seen.add(key);
            return true;
          })
          .slice(0, 6)
          .map(album => ({
            name: album.collectionName,
            artwork: album.artworkUrl100?.replace('100x100', '300x300'),
            year: album.releaseDate ? new Date(album.releaseDate).getFullYear() : null,
            trackCount: album.trackCount,
            url: album.collectionViewUrl
          }));

        if (artistAlbums[0]?.artworkUrl100) {
          artistInfo.image = artistAlbums[0].artworkUrl100.replace('100x100', '400x400');
        }
        if (artistAlbums[0]?.artistName) {
          artistInfo.name = artistAlbums[0].artistName;
          console.log(`📛 Artist name from iTunes: "${artistAlbums[0].artistName}"`);
        }
      }

      resolve();
    }));

    // 2. Fetch bio (using verified name, skip if already found during discovery)
    fetchPromises.push(new Promise(async (resolve) => {
      // If we already found bio during discovery, skip
      if (artistInfo.bio) {
        console.log(`📚 Bio already found during discovery, skipping additional search`);
        resolve();
        return;
      }

      // Try Last.fm with verified name
      try {
        console.log(`🔍 Last.fm bio: "${searchName}"`);
        const lastfmResult = await fetchLastfmBio(searchName);

        if (lastfmResult?.artist?.bio?.summary) {
          let bio = lastfmResult.artist.bio.summary
            .replace(/<a[^>]*>.*?<\/a>/gi, '')
            .replace(/<[^>]+>/g, '')
            .trim();

          if (bio.length > 50 && isLikelyEnglish(bio)) {
            artistInfo.bio = bio.substring(0, 500) + (bio.length > 500 ? '...' : '');
            artistInfo.bioSource = 'lastfm';
            console.log(`📚 Last.fm bio found for: "${searchName}"`);
            resolve();
            return;
          }
        }
      } catch (e) {}

      // Fallback removed - discovery phase handles "The X" variants now

      // Try iTunes/Apple Music - search for artist then scrape bio from their page
      try {
        const itunesSearchUrl = `https://itunes.apple.com/search?term=${encodeURIComponent(cleanArtistName)}&entity=musicArtist&limit=1`;
        const itunesResult = await new Promise((res) => {
          https.get(itunesSearchUrl, { timeout: 5000 }, (apiRes) => {
            let data = '';
            apiRes.on('data', chunk => data += chunk);
            apiRes.on('end', () => {
              try { res(JSON.parse(data)); } catch (e) { res(null); }
            });
          }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
        });

        if (itunesResult?.results?.[0]?.artistId) {
          const artist = itunesResult.results[0];
          const artistUrl = artist.artistLinkUrl;

          // Fetch the Apple Music artist page to scrape bio
          if (artistUrl) {
            const applePageHtml = await new Promise((res) => {
              https.get(artistUrl, { timeout: 6000, headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' } }, (apiRes) => {
                let data = '';
                apiRes.on('data', chunk => data += chunk);
                apiRes.on('end', () => res(data));
              }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
            });

            if (applePageHtml) {
              // Try to extract bio from Apple Music page - it's in a meta description or JSON-LD
              const descMatch = applePageHtml.match(/<meta\s+name="description"\s+content="([^"]+)"/i) ||
                               applePageHtml.match(/<meta\s+content="([^"]+)"\s+name="description"/i);
              if (descMatch && descMatch[1]) {
                let bio = descMatch[1].trim();
                // Filter out generic Apple Music descriptions
                if (bio.length > 80 && !bio.includes('Listen to music by') && !bio.includes('on Apple Music') && isLikelyEnglish(bio)) {
                  artistInfo.bio = bio.substring(0, 500) + (bio.length > 500 ? '...' : '');
                  console.log(`📚 Apple Music bio found for: "${cleanArtistName}"`);
                  resolve();
                  return;
                }
              }
            }
          }
        }
      } catch (e) {}

      // Try DuckDuckGo Instant Answer API (free, no key needed)
      try {
        const ddgUrl = `https://api.duckduckgo.com/?q=${encodeURIComponent(cleanArtistName + ' musician')}&format=json&no_redirect=1&skip_disambig=1`;
        const ddgResult = await new Promise((res) => {
          https.get(ddgUrl, { timeout: 5000, headers: { 'User-Agent': 'MakerRadio/1.0' } }, (apiRes) => {
            let data = '';
            apiRes.on('data', chunk => data += chunk);
            apiRes.on('end', () => {
              try { res(JSON.parse(data)); } catch (e) { res(null); }
            });
          }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
        });

        if (ddgResult?.Abstract && ddgResult.Abstract.length > 50 && isLikelyEnglish(ddgResult.Abstract)) {
          artistInfo.bio = ddgResult.Abstract;
          artistInfo.bioSource = 'duckduckgo';
          if (ddgResult.Image) {
            artistInfo.image = ddgResult.Image.startsWith('http') ? ddgResult.Image : `https://duckduckgo.com${ddgResult.Image}`;
          }
          console.log(`📚 DuckDuckGo found bio for: "${cleanArtistName}"`);
          resolve();
          return;
        }
      } catch (e) {}

      // Try "Chico CA" search for local artists (Maker Radio is based in Chico, California)
      // This helps find local bands/artists who may not have Wikipedia pages but have local presence
      try {
        const chicoQuery = `${cleanArtistName} Chico CA musician band`;
        const chicoUrl = `https://api.duckduckgo.com/?q=${encodeURIComponent(chicoQuery)}&format=json&no_redirect=1`;
        const chicoResult = await new Promise((res) => {
          https.get(chicoUrl, { timeout: 5000, headers: { 'User-Agent': 'MakerRadio/1.0' } }, (apiRes) => {
            let data = '';
            apiRes.on('data', chunk => data += chunk);
            apiRes.on('end', () => {
              try { res(JSON.parse(data)); } catch (e) { res(null); }
            });
          }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
        });

        if (chicoResult?.Abstract && chicoResult.Abstract.length > 30 && isLikelyEnglish(chicoResult.Abstract)) {
          artistInfo.bio = chicoResult.Abstract;
          artistInfo.bioSource = 'duckduckgo-chico';
          artistInfo.isLocalArtist = true;
          if (chicoResult.Image) {
            artistInfo.image = chicoResult.Image.startsWith('http') ? chicoResult.Image : `https://duckduckgo.com${chicoResult.Image}`;
          }
          console.log(`📚 DuckDuckGo (Chico CA) found local artist: "${cleanArtistName}"`);
          resolve();
          return;
        }

        // Also check RelatedTopics for Chico-related results
        if (chicoResult?.RelatedTopics?.length > 0) {
          const chicoRelated = chicoResult.RelatedTopics.find(topic =>
            topic.Text && (
              topic.Text.toLowerCase().includes('chico') ||
              topic.Text.toLowerCase().includes('california') ||
              topic.Text.toLowerCase().includes('butte county') ||
              topic.Text.toLowerCase().includes('northern california')
            )
          );
          if (chicoRelated?.Text) {
            artistInfo.bio = chicoRelated.Text;
            artistInfo.bioSource = 'duckduckgo-chico-related';
            artistInfo.isLocalArtist = true;
            if (chicoRelated.Icon?.URL) {
              artistInfo.image = chicoRelated.Icon.URL;
            }
            console.log(`📚 DuckDuckGo found Chico-related result for: "${cleanArtistName}"`);
            resolve();
            return;
          }
        }
      } catch (e) {}

      // Try Wikipedia as last resort (less accurate for music artists with common names)
      const wikiVariations = [
        `${cleanArtistName} (band)`,
        `${cleanArtistName} (musician)`,
        `${cleanArtistName} (DJ)`,
        `${cleanArtistName} (producer)`,
        `${cleanArtistName} (singer)`,
        `${cleanArtistName} (rapper)`,
        cleanArtistName  // Try plain name last as fallback
      ];

      for (const searchTerm of wikiVariations) {
        try {
          const wikiUrl = `https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(searchTerm.replace(/ /g, '_'))}`;
          const result = await new Promise((res) => {
            https.get(wikiUrl, { timeout: 4000, headers: { 'User-Agent': 'MakerRadio/1.0' } }, (apiRes) => {
              let data = '';
              apiRes.on('data', chunk => data += chunk);
              apiRes.on('end', () => {
                try {
                  const json = JSON.parse(data);
                  if (json.extract && json.type !== 'disambiguation' && json.type !== 'not_found') {
                    res(json);
                  } else {
                    res(null);
                  }
                } catch (e) { res(null); }
              });
            }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
          });

          if (result && isLikelyEnglish(result.extract)) {
            // Check if this is about an album/film/book instead of an artist
            const extract = result.extract.toLowerCase();
            const description = (result.description || '').toLowerCase();
            const isAlbumOrMedia = /\b(studio album|album by|is an album|is the .* album|soundtrack|film|movie|novel|book|television|tv series)\b/.test(extract) ||
                                   /\b(album|soundtrack|film|novel)\b/.test(description);

            if (isAlbumOrMedia) {
              console.log(`⏭️ Wikipedia skipping album/media result: "${searchTerm}"`);
              continue;
            }

            artistInfo.bio = result.extract;
            if (result.thumbnail?.source) {
              artistInfo.image = result.thumbnail.source.replace(/\/\d+px-/, '/400px-');
            }
            console.log(`📚 Wikipedia found: "${searchTerm}"`);
            resolve();
            return;
          }
        } catch (e) {}
      }

      resolve();
    }));

    // 3. Fetch YouTube video using VERIFIED name (this is the key improvement!)
    // For local artists, prioritize Maker Radio channel
    fetchPromises.push(new Promise(async (resolve) => {
      const localArtist = findArtist(searchName);
      const isLocal = localArtist?.local === true;

      const searchQueries = [];
      if (isLocal) {
        // For local artists, try Maker Radio channel first
        if (songTitle) {
          searchQueries.push(`${searchName} ${songTitle} Maker Radio`);
          searchQueries.push(`${searchName} Maker Radio`);
        } else {
          searchQueries.push(`${searchName} Maker Radio`);
        }
      }

      // Use verified name for YouTube search (e.g., "The Angel" instead of "Angel")
      console.log(`🔍 YouTube search: "${searchName} ${songTitle || ''}"`);
      searchQueries.push(songTitle ? `${searchName} ${songTitle}` : `${searchName} music`);

      // Also try original name if different
      if (searchName !== cleanArtistName) {
        searchQueries.push(songTitle ? `${cleanArtistName} ${songTitle}` : `${cleanArtistName} music`);
      }

      // For YouTube, we need BOTH artist AND song title match for generic names
      // Require STRONG match: either 2+ words match, or a unique word matches
      const songTitleWords = songTitle ? songTitle.toLowerCase().split(/\s+/).filter(w => w.length > 3) : [];
      // Common words that appear in many song titles - don't count these as strong matches
      const commonWords = new Set(['the', 'and', 'for', 'with', 'from', 'you', 'your', 'love', 'baby', 'time', 'night', 'day', 'heart', 'life', 'world', 'angels', 'glory', 'heaven', 'realms']);
      const uniqueSongWords = songTitleWords.filter(w => !commonWords.has(w));

      for (const query of searchQueries) {
        try {
          const result = await youtubeSearch.GetListByKeyword(query, false, 5, [{ type: 'video' }]);
          const items = result.items || [];

          for (const video of items) {
            const titleLower = (video.title || '').toLowerCase();
            const verifiedLower = searchName.toLowerCase();
            const originalLower = cleanArtistName.toLowerCase();

            // Check for artist name match
            const hasArtist = titleLower.includes(verifiedLower) ||
                              titleLower.includes(originalLower) ||
                              titleLower.includes('maker radio');

            // For generic names, require STRONG song title match:
            // Either 2+ words match, OR a unique/specific word matches (like "groove")
            const matchingWords = songTitleWords.filter(word => titleLower.includes(word));
            const matchingUniqueWords = uniqueSongWords.filter(word => titleLower.includes(word));
            const hasStrongSongMatch = matchingWords.length >= 2 || matchingUniqueWords.length >= 1;
            const hasAnySongMatch = matchingWords.length >= 1;

            // For generic names, require BOTH artist AND strong song title match
            // For non-generic names, just artist match is sufficient
            if (isGenericName && songTitle) {
              // Must have artist + strong song match for generic names
              if (hasArtist && hasStrongSongMatch) {
                artistInfo.youtube = {
                  videoId: video.id,
                  thumbnail: `https://img.youtube.com/vi/${video.id}/mqdefault.jpg`,
                  url: `https://www.youtube.com/watch?v=${video.id}`,
                  title: video.title
                };
                console.log(`🎬 YouTube (strong match - ${matchingWords.join(',')}): "${video.title}"`);
                resolve();
                return;
              }
            } else if (hasArtist) {
              // For non-generic names, artist match is enough
              artistInfo.youtube = {
                videoId: video.id,
                thumbnail: `https://img.youtube.com/vi/${video.id}/mqdefault.jpg`,
                url: `https://www.youtube.com/watch?v=${video.id}`,
                title: video.title
              };
              console.log(`🎬 YouTube found: "${video.title}"`);
              resolve();
              return;
            }
          }
        } catch (e) {}
      }

      // Fallback: For generic names with no good match, try searching just the song title
      if (isGenericName && songTitle && !artistInfo.youtube) {
        try {
          console.log(`🔍 YouTube fallback (song title only): "${songTitle}"`);
          const result = await youtubeSearch.GetListByKeyword(songTitle, false, 3, [{ type: 'video' }]);
          for (const video of (result.items || [])) {
            const titleLower = (video.title || '').toLowerCase();
            // Accept if title contains significant words from song title
            if (songTitleWords.some(word => titleLower.includes(word))) {
              artistInfo.youtube = {
                videoId: video.id,
                thumbnail: `https://img.youtube.com/vi/${video.id}/mqdefault.jpg`,
                url: `https://www.youtube.com/watch?v=${video.id}`,
                title: video.title
              };
              console.log(`🎬 YouTube (song match): "${video.title}"`);
              resolve();
              return;
            }
          }
        } catch (e) {}
      }

      // Final fallback: No validation, just return first result (better than nothing)
      if (!artistInfo.youtube) {
        try {
          const fallbackQuery = songTitle ? `${searchName} ${songTitle}` : `${searchName} music`;
          const result = await youtubeSearch.GetListByKeyword(fallbackQuery, false, 1, [{ type: 'video' }]);
          if (result.items?.[0]) {
            const video = result.items[0];
            artistInfo.youtube = {
              videoId: video.id,
              thumbnail: `https://img.youtube.com/vi/${video.id}/mqdefault.jpg`,
              url: `https://www.youtube.com/watch?v=${video.id}`,
              title: video.title
            };
            console.log(`🎬 YouTube fallback (unvalidated): "${video.title}"`);
          }
        } catch (e) {}
      }

      resolve();
    }));

    // Wait for all fetches and return combined data
    Promise.all(fetchPromises).then(() => {
      // Fallback cascade for artist image:
      // 1. Wikipedia image (already set if found)
      // 2. iTunes album art (already set if found, may be overridden by Wiki)
      // 3. YouTube thumbnail (use if still no image)
      if (!artistInfo.image && artistInfo.youtube?.thumbnail) {
        artistInfo.image = artistInfo.youtube.thumbnail.replace('mqdefault', 'hqdefault');
        artistInfo.imageSource = 'youtube';
        console.log(`🖼️ Using YouTube thumbnail as artist image for: ${artistInfo.name}`);
      }
      // 4. First album artwork if still nothing
      if (!artistInfo.image && artistInfo.albums?.length > 0 && artistInfo.albums[0].artwork) {
        artistInfo.image = artistInfo.albums[0].artwork;
        artistInfo.imageSource = 'itunes-album';
        console.log(`🖼️ Using album art as artist image for: ${artistInfo.name}`);
      }

      // Include verification result if artist was extracted from title
      if (artistVerification) {
        artistInfo.verification = artistVerification;
      }

      // CROSS-VALIDATION: Check if we have conflicting data sources for generic names
      // This helps identify when different APIs returned different "Angel"s
      if (isGenericName) {
        artistInfo.isGenericName = true;

        // Calculate data confidence based on source agreement
        let dataConfidence = 'high';
        const sources = [];
        if (artistInfo.bioSource) sources.push(artistInfo.bioSource);
        if (artistInfo.imageSource) sources.push(artistInfo.imageSource);
        if (artistInfo.albums?.length > 0) sources.push('itunes-discography');

        // Check for potential conflicts
        const hasBio = !!artistInfo.bio;
        const hasImage = !!artistInfo.image;
        const hasDiscography = artistInfo.albums?.length > 0;

        // If bio mentions specific era/genre that doesn't match discography, flag it
        if (hasBio && hasDiscography) {
          const bioLower = artistInfo.bio.toLowerCase();
          const firstAlbumYear = artistInfo.albums[0]?.year;

          // Check for era mismatch (e.g., bio mentions 1970s but albums are from 2020s)
          const bioMentions70s = /\b197\d\b/.test(artistInfo.bio) || /\b(seventies|70s|1970s)\b/i.test(artistInfo.bio);
          const bioMentions80s = /\b198\d\b/.test(artistInfo.bio) || /\b(eighties|80s|1980s)\b/i.test(artistInfo.bio);
          const recentAlbum = firstAlbumYear && firstAlbumYear >= 2015;

          if ((bioMentions70s || bioMentions80s) && recentAlbum) {
            dataConfidence = 'low';
            artistInfo.dataConflict = 'era-mismatch';
            console.log(`⚠️ Era mismatch for "${cleanArtistName}": bio mentions ${bioMentions70s ? '1970s' : '1980s'}, but album from ${firstAlbumYear}`);
          }
        }

        // If we have no bio but have discography, confidence is medium
        if (!hasBio && hasDiscography) {
          dataConfidence = 'medium';
        }

        // If we only have fallback image, confidence is lower
        if (hasImage && !hasBio && !hasDiscography) {
          dataConfidence = 'low';
        }

        artistInfo.dataConfidence = dataConfidence;
        artistInfo.dataSources = sources;

        // Log cross-validation result
        console.log(`🔍 Cross-validation for generic name "${cleanArtistName}": ${dataConfidence} confidence (sources: ${sources.join(', ')})`);
      }

      res.writeHead(200);
      res.end(JSON.stringify(artistInfo));
    });
    return;
  }

  // Bandcamp search - GET /bandcamp?q=artist+title
  if (req.url.startsWith('/bandcamp?') || req.url.startsWith('/bandcamp/?')) {
    const urlParams = new URL(req.url, `http://localhost:${WS_PORT}`);
    const query = urlParams.searchParams.get('q');

    if (!query) {
      res.writeHead(400);
      res.end(JSON.stringify({ error: 'Missing search query' }));
      return;
    }

    // Scrape Bandcamp search results
    const searchUrl = `https://bandcamp.com/search?q=${encodeURIComponent(query)}`;

    https.get(searchUrl, {
      timeout: 10000,
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
      }
    }, (apiRes) => {
      let html = '';
      apiRes.on('data', chunk => html += chunk);
      apiRes.on('end', () => {
        try {
          // Extract first result's image from HTML
          // Look for: <div class="art"><img src="...">
          const imgMatch = html.match(/<div class="art">\s*<img[^>]*src="([^"]+)"/);
          // Look for result URL - the actual track/album link
          const urlMatch = html.match(/<div class="itemurl">\s*<a[^>]*href="([^"]+)"/);
          // Fallback: Look for heading link
          const headingUrlMatch = html.match(/<div class="heading">\s*<a[^>]*href="([^"]+)"/);
          // Look for title
          const titleMatch = html.match(/<div class="heading">\s*<a[^>]*>([^<]+)</);
          // Look for artist/subhead
          const artistMatch = html.match(/<div class="subhead">\s*(?:by\s+)?([^<]+)</);

          if (imgMatch && imgMatch[1]) {
            // Bandcamp images can be sized by replacing _10 with _16 for larger
            let imageUrl = imgMatch[1].replace(/_\d+\./, '_16.');

            // Clean HTML entities and whitespace from title/artist
            const cleanText = (text) => text
              .replace(/&#39;/g, "'")
              .replace(/&amp;/g, '&')
              .replace(/&quot;/g, '"')
              .replace(/\s+/g, ' ')
              .trim();

            let resultUrl = urlMatch ? urlMatch[1] : (headingUrlMatch ? headingUrlMatch[1] : null);
            if (resultUrl) {
              resultUrl = resultUrl.replace(/&amp;/g, '&');
            }

            res.writeHead(200);
            res.end(JSON.stringify({
              found: true,
              thumbnail: imageUrl,
              url: resultUrl || `https://bandcamp.com/search?q=${encodeURIComponent(query)}`,
              title: titleMatch ? cleanText(titleMatch[1]) : '',
              artist: artistMatch ? cleanText(artistMatch[1]) : ''
            }));
          } else {
            res.writeHead(200);
            res.end(JSON.stringify({ found: false }));
          }
        } catch (e) {
          console.log('Bandcamp parse error:', e.message);
          res.writeHead(200);
          res.end(JSON.stringify({ found: false, error: 'Parse error' }));
        }
      });
    }).on('error', (e) => {
      res.writeHead(200);
      res.end(JSON.stringify({ found: false, error: e.message }));
    }).on('timeout', function() {
      this.destroy();
      res.writeHead(200);
      res.end(JSON.stringify({ found: false, error: 'Timeout' }));
    });
    return;
  }

  // YouTube search - GET /youtube?q=artist+title
  if (req.url.startsWith('/youtube?') || req.url.startsWith('/youtube/?')) {
    const urlParams = new URL(req.url, `http://localhost:${WS_PORT}`);
    const query = urlParams.searchParams.get('q');

    if (!query) {
      res.writeHead(400);
      res.end(JSON.stringify({ error: 'Missing search query' }));
      return;
    }

    // Search YouTube using youtube-search-api (scrapes YouTube directly)
    youtubeSearch.GetListByKeyword(query, false, 1, [{ type: 'video' }])
      .then(result => {
        const items = result.items || [];

        if (items.length > 0) {
          const video = items[0];
          const videoId = video.id;

          res.writeHead(200);
          res.end(JSON.stringify({
            found: true,
            videoId,
            thumbnail: videoId ? `https://img.youtube.com/vi/${videoId}/mqdefault.jpg` : null,
            videoUrl: videoId ? `https://www.youtube.com/watch?v=${videoId}` : null,
            title: video.title || ''
          }));
        } else {
          res.writeHead(200);
          res.end(JSON.stringify({ found: false }));
        }
      })
      .catch(e => {
        console.log('YouTube search error:', e.message);
        res.writeHead(200);
        res.end(JSON.stringify({ found: false, error: e.message }));
      });
    return;
  }

  // Get all artists - GET /artists
  if (req.url === '/artists' || req.url === '/artists/') {
    res.writeHead(200);
    res.end(JSON.stringify({
      count: Object.keys(artistsDb.artists).length,
      artists: artistsDb.artists
    }, null, 2));
    return;
  }

  // Admin: Add/update artist - POST /artist
  if (req.url === '/artist' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', () => {
      try {
        const data = JSON.parse(body);
        if (!data.name) {
          res.writeHead(400);
          res.end(JSON.stringify({ error: 'Missing artist name' }));
          return;
        }

        const key = data.name.toLowerCase().trim();
        artistsDb.artists[key] = {
          name: data.name,
          local: data.local || false,
          city: data.city || '',
          genre: data.genre || '',
          bio: data.bio || '',
          links: {
            bandcamp: data.links?.bandcamp || '',
            spotify: data.links?.spotify || '',
            soundcloud: data.links?.soundcloud || '',
            youtube: data.links?.youtube || '',
            website: data.links?.website || '',
            instagram: data.links?.instagram || '',
            tipjar: data.links?.tipjar || ''
          }
        };

        if (saveArtistsDb()) {
          console.log(`🎤 Added/updated artist: ${data.name}`);
          res.writeHead(200);
          res.end(JSON.stringify({ success: true, artist: artistsDb.artists[key] }));
        } else {
          res.writeHead(500);
          res.end(JSON.stringify({ error: 'Failed to save' }));
        }
      } catch (e) {
        res.writeHead(400);
        res.end(JSON.stringify({ error: 'Invalid JSON' }));
      }
    });
    return;
  }

  // POST /feedback - Submit feedback about wrong content
  if (req.url === '/feedback' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', () => {
      try {
        const data = JSON.parse(body);

        // Validate required fields
        if (!data.content_type || !data.issue) {
          res.writeHead(400);
          res.end(JSON.stringify({ error: 'Missing content_type or issue' }));
          return;
        }

        // Create the report
        const report = addFeedbackReport({
          content_type: data.content_type,  // main-image, artist-image, bio
          issue: data.issue,                // wrong-image, wrong-artist, wrong-info, other
          song_id: data.song_id || null,
          artist: data.artist || '',
          title: data.title || '',
          current_value: data.current_value || '',
          current_source: data.current_source || '',
          meta: data.meta || {}
        });

        res.writeHead(200);
        res.end(JSON.stringify({ success: true, feedback_id: report.id }));
      } catch (e) {
        res.writeHead(400);
        res.end(JSON.stringify({ error: 'Invalid JSON' }));
      }
    });
    return;
  }

  // GET /feedback - List all feedback reports (for admin review)
  if ((req.url === '/feedback' || req.url === '/feedback/') && req.method === 'GET') {
    const pending = feedbackData.reports.filter(r => r.status === 'pending');
    const resolved = feedbackData.reports.filter(r => r.status !== 'pending');

    res.writeHead(200);
    res.end(JSON.stringify({
      total: feedbackData.reports.length,
      pending: pending.length,
      resolved: resolved.length,
      reports: feedbackData.reports.slice(-50).reverse(),  // Last 50, newest first
      blacklist: feedbackData.blacklist,
      corrections: feedbackData.corrections || {},
      improvements: feedbackData.improvements?.slice(-20) || []
    }, null, 2));
    return;
  }

  // ============================================
  // AGENT RELAY ENDPOINTS
  // ============================================

  // POST /agent/register - Remote agent announces itself
  if (req.url === '/agent/register' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', () => {
      try {
        const data = JSON.parse(body);
        agentState.registered = true;
        agentState.name = data.name || 'RadioDJ Agent';
        agentState.lastSeen = new Date().toISOString();
        agentState.capabilities = data.capabilities || [];
        saveAgentState();

        console.log(`🤖 Agent registered: "${agentState.name}"`);

        res.writeHead(200);
        res.end(JSON.stringify({
          success: true,
          message: `Welcome, ${agentState.name}!`,
          pendingMessages: agentState.inbox.filter(m => m.status === 'pending').length
        }));
      } catch (e) {
        res.writeHead(400);
        res.end(JSON.stringify({ error: 'Invalid JSON' }));
      }
    });
    return;
  }

  // GET /agent/inbox - Remote agent polls for messages
  if (req.url === '/agent/inbox' && req.method === 'GET') {
    agentState.lastSeen = new Date().toISOString();
    saveAgentState();

    const pending = agentState.inbox.filter(m => m.status === 'pending');

    res.writeHead(200);
    res.end(JSON.stringify({
      messages: pending,
      count: pending.length
    }));
    return;
  }

  // POST /agent/response - Remote agent sends a response
  if (req.url === '/agent/response' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', () => {
      try {
        const data = JSON.parse(body);
        agentState.lastSeen = new Date().toISOString();

        if (!data.messageId || !data.response) {
          res.writeHead(400);
          res.end(JSON.stringify({ error: 'Missing messageId or response' }));
          return;
        }

        const msg = receiveFromAgent(data.messageId, data.response);
        console.log(`🤖 Agent response received for message ${data.messageId}`);

        res.writeHead(200);
        res.end(JSON.stringify({ success: true, responseId: msg.id }));
      } catch (e) {
        res.writeHead(400);
        res.end(JSON.stringify({ error: 'Invalid JSON' }));
      }
    });
    return;
  }

  // POST /agent/send - Send a message TO the remote agent (used by local Claude)
  if (req.url === '/agent/send' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', () => {
      try {
        const data = JSON.parse(body);

        if (!data.message) {
          res.writeHead(400);
          res.end(JSON.stringify({ error: 'Missing message' }));
          return;
        }

        const msg = sendToAgent(data.message, data.from || 'claude-local');
        console.log(`📤 Message queued for agent: ${msg.id}`);

        res.writeHead(200);
        res.end(JSON.stringify({
          success: true,
          messageId: msg.id,
          agentOnline: isAgentOnline()
        }));
      } catch (e) {
        res.writeHead(400);
        res.end(JSON.stringify({ error: 'Invalid JSON' }));
      }
    });
    return;
  }

  // GET /agent/status - Check agent status and recent messages
  if (req.url === '/agent/status' && req.method === 'GET') {
    res.writeHead(200);
    res.end(JSON.stringify({
      registered: agentState.registered,
      name: agentState.name,
      online: isAgentOnline(),
      lastSeen: agentState.lastSeen,
      pendingMessages: agentState.inbox.filter(m => m.status === 'pending').length,
      unreadResponses: agentState.outbox.length,
      capabilities: agentState.capabilities || []
    }));
    return;
  }

  // GET /agent/responses - Get responses from the remote agent
  if (req.url === '/agent/responses' && req.method === 'GET') {
    const responses = [...agentState.outbox];
    // Clear outbox after reading
    agentState.outbox = [];
    saveAgentState();

    res.writeHead(200);
    res.end(JSON.stringify({
      responses: responses,
      count: responses.length
    }));
    return;
  }

  // GET /agent/history - Get conversation history
  if (req.url === '/agent/history' && req.method === 'GET') {
    res.writeHead(200);
    res.end(JSON.stringify({
      history: agentState.history.slice(-50),  // Last 50 messages
      total: agentState.history.length
    }));
    return;
  }

  // POST /agent/notify - Agent pushes notifications (alerts, status changes)
  if (req.url === '/agent/notify' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', () => {
      try {
        const data = JSON.parse(body);
        const { type, message, data: notificationData } = data;

        if (!type || !message) {
          res.writeHead(400);
          res.end(JSON.stringify({ error: 'type and message are required' }));
          return;
        }

        // Valid notification types
        const validTypes = ['alert', 'status_change', 'song_ended', 'queue_empty', 'error', 'task_complete', 'info'];
        if (!validTypes.includes(type)) {
          res.writeHead(400);
          res.end(JSON.stringify({ error: 'Invalid notification type', validTypes }));
          return;
        }

        const notification = {
          id: 'notif_' + Date.now() + '_' + Math.random().toString(36).substr(2, 9),
          type,
          message,
          data: notificationData || {},
          timestamp: new Date().toISOString()
        };

        agentState.notifications = agentState.notifications || [];
        agentState.notifications.push(notification);
        agentState.lastSeen = new Date().toISOString();

        // Keep last 100 notifications
        if (agentState.notifications.length > 100) {
          agentState.notifications = agentState.notifications.slice(-100);
        }

        saveAgentState();
        console.log(`🔔 Agent notification: [${type}] ${message}`);

        res.writeHead(200);
        res.end(JSON.stringify({ success: true, id: notification.id }));
      } catch (e) {
        res.writeHead(400);
        res.end(JSON.stringify({ error: 'Invalid JSON: ' + e.message }));
      }
    });
    return;
  }

  // Temporary file download endpoint
  // Cleanup UI
  if (req.url === "/cleanup" && req.method === "GET") {
    const filePath = "/home/erinb/cleanup.html";
    try {
      const content = fs.readFileSync(filePath, "utf8");
      res.writeHead(200, {"Content-Type": "text/html"});
      res.end(content);
    } catch (e) {
      res.writeHead(404);
      res.end("File not found");
    }
    return;
  }

  if (req.url === "/download/server.js" && req.method === "GET") {
    const filePath = "/tmp/makerradio-server-updated.js";
    try {
      const content = fs.readFileSync(filePath, "utf8");
      res.writeHead(200, {"Content-Type": "application/javascript"});
      res.end(content);
    } catch (e) {
      res.writeHead(404);
      res.end("File not found");
    }
    return;
  }

  // GET /agent/notifications - Local Claude retrieves notifications
  if (req.url.startsWith('/agent/notifications') && req.method === 'GET') {
    const urlParams = new URL(req.url, `http://localhost:${WS_PORT}`);
    const clearAfterRead = urlParams.searchParams.get('clear') !== 'false';

    agentState.notifications = agentState.notifications || [];
    const notifications = [...agentState.notifications];

    if (clearAfterRead) {
      agentState.notifications = [];
      saveAgentState();
    }

    res.writeHead(200);
    res.end(JSON.stringify({
      notifications,
      count: notifications.length,
      cleared: clearAfterRead
    }));
    return;
  }


  // GET /bio-alternatives - Fetch alternative bios from multiple sources
  if (req.url.startsWith('/bio-alternatives?')) {
    const urlParams = new URL(req.url, `http://localhost:${WS_PORT}`);
    const artistName = urlParams.searchParams.get('artist');
    const currentBio = urlParams.searchParams.get('current') || '';

    if (!artistName) {
      res.writeHead(400);
      res.end(JSON.stringify({ error: 'Missing artist name' }));
      return;
    }

    const alternatives = [];
    const artistKey = artistName.toLowerCase().trim();

    // Check if we have a stored user correction
    if (feedbackData.corrections?.bios?.[artistKey]) {
      const correction = feedbackData.corrections.bios[artistKey];
      alternatives.push({
        bio: correction.bio,
        source: 'user_correction',
        label: 'Previously Corrected'
      });
    }

    // Fetch from multiple sources in parallel
    const fetchPromises = [];

    // Last.fm
    fetchPromises.push(new Promise(async (resolve) => {
      try {
        const url = `https://ws.audioscrobbler.com/2.0/?method=artist.getinfo&artist=${encodeURIComponent(artistName)}&api_key=b25b959554ed76058ac220b7b2e0a026&format=json`;
        const result = await new Promise((res) => {
          https.get(url, { timeout: 5000 }, (apiRes) => {
            let data = '';
            apiRes.on('data', chunk => data += chunk);
            apiRes.on('end', () => {
              try { res(JSON.parse(data)); } catch (e) { res(null); }
            });
          }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
        });

        if (result?.artist?.bio?.summary) {
          let bio = result.artist.bio.summary
            .replace(/<a[^>]*>.*?<\/a>/gi, '')
            .replace(/<[^>]+>/g, '')
            .trim();
          if (bio.length > 50 && !isBioBlacklistedForArtist(artistName, bio)) {
            resolve({ bio: bio.substring(0, 500), source: 'lastfm', label: 'Last.fm' });
            return;
          }
        }
      } catch (e) {}
      resolve(null);
    }));

    // Wikipedia
    fetchPromises.push(new Promise(async (resolve) => {
      const variations = [`${artistName} (musician)`, `${artistName} (band)`, artistName];
      for (const term of variations) {
        try {
          const url = `https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(term.replace(/ /g, '_'))}`;
          const result = await new Promise((res) => {
            https.get(url, { timeout: 4000, headers: { 'User-Agent': 'MakerRadio/1.0' } }, (apiRes) => {
              let data = '';
              apiRes.on('data', chunk => data += chunk);
              apiRes.on('end', () => {
                try { res(JSON.parse(data)); } catch (e) { res(null); }
              });
            }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
          });

          if (result?.extract && result.type !== 'disambiguation' && !isBioBlacklistedForArtist(artistName, result.extract)) {
            resolve({ bio: result.extract.substring(0, 500), source: 'wikipedia', label: 'Wikipedia' });
            return;
          }
        } catch (e) {}
      }
      resolve(null);
    }));

    // DuckDuckGo
    fetchPromises.push(new Promise(async (resolve) => {
      try {
        const url = `https://api.duckduckgo.com/?q=${encodeURIComponent(artistName + ' musician')}&format=json&no_redirect=1`;
        const result = await new Promise((res) => {
          https.get(url, { timeout: 5000, headers: { 'User-Agent': 'MakerRadio/1.0' } }, (apiRes) => {
            let data = '';
            apiRes.on('data', chunk => data += chunk);
            apiRes.on('end', () => {
              try { res(JSON.parse(data)); } catch (e) { res(null); }
            });
          }).on('error', () => res(null)).on('timeout', function() { this.destroy(); res(null); });
        });

        if (result?.Abstract && result.Abstract.length > 50 && !isBioBlacklistedForArtist(artistName, result.Abstract)) {
          resolve({ bio: result.Abstract, source: 'duckduckgo', label: 'DuckDuckGo' });
          return;
        }
      } catch (e) {}
      resolve(null);
    }));

    // Wait for all sources
    const results = await Promise.all(fetchPromises);
    results.forEach(r => { if (r) alternatives.push(r); });

    // Filter out the current bio if it matches any alternative
    const filteredAlternatives = alternatives.filter(alt =>
      !currentBio || !alt.bio.substring(0, 50).includes(currentBio.substring(0, 50))
    );

    res.writeHead(200);
    res.end(JSON.stringify({
      artist: artistName,
      alternatives: filteredAlternatives.slice(0, 3),
      allowCustom: true
    }));
    return;
  }

  // Serve player widget
  if (req.url === '/player' || req.url === '/player.html') {
    const playerPath = path.join(__dirname, 'player.html');
    if (fs.existsSync(playerPath)) {
      try {
        const playerHtml = fs.readFileSync(playerPath, 'utf8');
        res.setHeader('Content-Type', 'text/html; charset=utf-8');
        res.setHeader('Cache-Control', 'public, max-age=3600');
        res.writeHead(200);
        res.end(playerHtml);
        return;
      } catch (err) {}
    }
    res.writeHead(404);
    res.end(JSON.stringify({ error: 'Player not found' }));
    return;
  }

  // Serve branding video for song transitions
  if (req.url === '/branding-video' || req.url === '/branding-video.mp4') {
    const videoPath = path.join(__dirname, 'branding-video.mp4');

    if (fs.existsSync(videoPath)) {
      const stat = fs.statSync(videoPath);
      const fileSize = stat.size;
      const range = req.headers.range;

      if (range) {
        // Handle range requests for video seeking
        const parts = range.replace(/bytes=/, '').split('-');
        const start = parseInt(parts[0], 10);
        const end = parts[1] ? parseInt(parts[1], 10) : fileSize - 1;
        const chunksize = end - start + 1;
        const file = fs.createReadStream(videoPath, { start, end });

        res.writeHead(206, {
          'Content-Range': `bytes ${start}-${end}/${fileSize}`,
          'Accept-Ranges': 'bytes',
          'Content-Length': chunksize,
          'Content-Type': 'video/mp4',
          'Cache-Control': 'public, max-age=86400'
        });
        file.pipe(res);
      } else {
        res.writeHead(200, {
          'Content-Length': fileSize,
          'Content-Type': 'video/mp4',
          'Cache-Control': 'public, max-age=86400'
        });
        fs.createReadStream(videoPath).pipe(res);
      }
      return;
    }

    // Return 404 if no video file exists yet
    res.writeHead(404);
    res.end(JSON.stringify({ error: 'Branding video not found. Place branding-video.mp4 in the server directory.' }));
    return;
  }

  // Serve logo image
  if (req.url === '/logo' || req.url === '/logo.jpg' || req.url === '/logo.webp') {
    // Try webp first, then jpg
    const webpPath = path.join(__dirname, 'logo.webp');
    const jpgPath = path.join(__dirname, 'logo.jpg');

    if (fs.existsSync(webpPath)) {
      try {
        const logoData = fs.readFileSync(webpPath);
        res.setHeader('Content-Type', 'image/webp');
        res.setHeader('Cache-Control', 'public, max-age=86400');
        res.writeHead(200);
        res.end(logoData);
        return;
      } catch (err) {}
    }

    if (fs.existsSync(jpgPath)) {
      try {
        const logoData = fs.readFileSync(jpgPath);
        res.setHeader('Content-Type', 'image/jpeg');
        res.setHeader('Cache-Control', 'public, max-age=86400');
        res.writeHead(200);
        res.end(logoData);
        return;
      } catch (err) {}
    }

    res.writeHead(404);
    res.end(JSON.stringify({ error: 'Logo not found' }));
    return;
  }

  // Default: basic info
  res.writeHead(200);
  res.end(JSON.stringify({
    service: 'Maker Radio WebSocket Server',
    listeners: listeners.size,
    endpoints: {
      websocket: `ws://HOST:${WS_PORT}`,
      stats: '/stats',
      listeners: '/listeners',
      health: '/health',
      artwork: '/artwork/{song_id}',
      logo: '/logo',
      branding_video: '/branding-video'
    }
  }, null, 2));
});

// ============================================
// WEBSOCKET SERVER
// ============================================
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws, req) => {
  const listener = addListener(ws, req);

  // Send current song immediately on connect
  if (currentSong) {
    ws.send(JSON.stringify({
      type: 'nowplaying',
      data: currentSong,
      listeners: listeners.size
    }));
  }

  // Send welcome message
  ws.send(JSON.stringify({
    type: 'welcome',
    message: 'Connected to Maker Radio',
    listener: {
      city: listener.city,
      country: listener.country
    }
  }));

  ws.on('close', () => removeListener(ws));
  ws.on('error', (error) => {
    console.error('WebSocket error:', error.message);
    removeListener(ws);
  });
  ws.on('pong', () => { ws.isAlive = true; });
});

// Heartbeat to detect dead connections
const heartbeat = setInterval(() => {
  for (const [ws] of listeners) {
    if (ws.isAlive === false) {
      removeListener(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

// ============================================
// POLLING & BROADCASTING
// ============================================
async function pollNowPlaying() {
  let newSong = await fetchNowPlaying();

  // Apply song corrections for known metadata errors
  newSong = applySongCorrections(newSong);

  if (songChanged(newSong, currentSong)) {
    currentSong = newSong;
    // Record when this song started (for client-side sync with audio buffer)
    if (currentSong) {
      currentSong.songStartedAt = Date.now();
    }
    console.log(`🎵 Now playing: ${newSong?.artist} - ${newSong?.title}`);

    // Fetch artwork in background (don't block broadcast)
    if (newSong) {
      fetchAndCacheArtwork(newSong.song_id, newSong.artist, newSong.title, newSong.originalTitle, {
        artistExtractedFromTitle: newSong.artistExtractedFromTitle || false,
        isNonMusic: newSong.isNonMusic || false,
        nonMusicType: newSong.nonMusicType || null
      }).then(result => {
          if (result.url && result.confidence >= 50) {
            // Only use artwork if confidence is 50% or higher to avoid wrong matches
            currentSong.artwork = result.url;
            currentSong.artworkConfidence = result.confidence;
            currentSong.artworkMeta = result.meta;
            cacheArtwork(currentSong.song_id, result.url);

            // If artist is unknown/empty but we found one from iTunes/Deezer, use it
            const originalArtist = currentSong.artist?.toLowerCase() || '';
            const isUnknown = !originalArtist || originalArtist === 'unknown artist' || originalArtist === 'unknown';
            if (isUnknown && result.meta?.resultArtist) {
              currentSong.artist = result.meta.resultArtist;
              currentSong.artistSource = 'scraped';
              console.log(`🎤 Artist scraped: "${result.meta.resultArtist}"`);
            }

            // Re-broadcast with artwork (and possibly updated artist)
            broadcast({
              type: 'nowplaying',
              data: currentSong,
              listeners: listeners.size
            });
          } else {
            // Low confidence or no result - try to use discography album cover as fallback
            console.log(`⚠️ Artwork rejected (confidence: ${result.confidence || 0}%) for: "${newSong.artist}" - "${newSong.title}", trying discography fallback...`);

            // Fetch artist info to get discography
            const artistInfoUrl = `http://localhost:${WS_PORT}/artist-info?name=${encodeURIComponent(newSong.artist)}`;
            https.get(artistInfoUrl.replace('http://', 'https://').replace(`:${WS_PORT}`, ''), { timeout: 5000 }, (res) => {
              // Use internal fetch instead
            }).on('error', () => {});

            // Simpler approach: search iTunes for artist albums directly
            const itunesArtistUrl = `https://itunes.apple.com/search?term=${encodeURIComponent(newSong.artist)}&entity=album&limit=1`;
            https.get(itunesArtistUrl, { timeout: 5000 }, (apiRes) => {
              let data = '';
              apiRes.on('data', chunk => data += chunk);
              apiRes.on('end', () => {
                try {
                  const json = JSON.parse(data);
                  if (json.results?.[0]?.artworkUrl100) {
                    const fallbackArt = json.results[0].artworkUrl100.replace('100x100', '600x600');
                    currentSong.artwork = fallbackArt;
                    currentSong.artworkConfidence = 30; // Mark as fallback
                    currentSong.artworkSource = 'discography-fallback';
                    cacheArtwork(currentSong.song_id, fallbackArt);
                    console.log(`🎨 Using discography fallback for: "${newSong.artist}"`);

                    // Re-broadcast with fallback artwork
                    broadcast({
                      type: 'nowplaying',
                      data: currentSong,
                      listeners: listeners.size
                    });
                  }
                } catch (e) {}
              });
            }).on('error', () => {});
          }
        })
        .catch(err => console.error('Artwork fetch error:', err));
    }

    // Broadcast immediately (artwork may come later)
    const sent = broadcast({
      type: 'nowplaying',
      data: currentSong,
      listeners: listeners.size
    });

    if (sent > 0) {
      console.log(`📡 Broadcast to ${sent} listeners`);
    }
  }
}

// ============================================
// START SERVER
// ============================================
async function start() {
  console.log('🎙️  Maker Radio WebSocket Server');
  console.log('================================');
  console.log(`📡 Polling API: ${API_BASE}`);
  console.log(`🖼️  Artwork cache: ${ARTWORK_DIR}`);

  // Initial fetch
  currentSong = await fetchNowPlaying();
  // Apply song corrections for known metadata errors
  currentSong = applySongCorrections(currentSong);
  if (currentSong) {
    console.log(`🎵 Current song: ${currentSong.artist} - ${currentSong.title}`);
    // Pre-fetch artwork for current song
    const result = await fetchAndCacheArtwork(currentSong.song_id, currentSong.artist, currentSong.title, currentSong.originalTitle, {
      artistExtractedFromTitle: currentSong.artistExtractedFromTitle || false,
      isNonMusic: currentSong.isNonMusic || false,
      nonMusicType: currentSong.nonMusicType || null
    });
    if (result.url) {
      currentSong.artwork = result.url;
      currentSong.artworkConfidence = result.confidence;
      currentSong.artworkMeta = result.meta;
      cacheArtwork(currentSong.song_id, result.url);

      // If artist is unknown/empty but we found one from iTunes/Deezer, use it
      const originalArtist = currentSong.artist?.toLowerCase() || '';
      const isUnknown = !originalArtist || originalArtist === 'unknown artist' || originalArtist === 'unknown';
      if (isUnknown && result.meta?.resultArtist) {
        currentSong.artist = result.meta.resultArtist;
        currentSong.artistSource = 'scraped';
        console.log(`🎤 Artist scraped: "${result.meta.resultArtist}"`);
      }
    }
  }

  // Start polling
  setInterval(pollNowPlaying, POLL_INTERVAL);

  server.listen(WS_PORT, () => {
    console.log(`\n🚀 WebSocket server running on port ${WS_PORT}`);
    console.log(`   WebSocket: ws://localhost:${WS_PORT}`);
    console.log(`   Stats:     http://localhost:${WS_PORT}/stats`);
    console.log(`   Artwork:   http://localhost:${WS_PORT}/artwork/{id}`);
    console.log(`   Logo:      http://localhost:${WS_PORT}/logo`);
  });
}

start();

// Graceful shutdown - save caches
process.on('SIGTERM', () => {
  console.log('\n👋 Shutting down...');
  saveArtworkCache();
  saveArtistsDb();
  saveFeedback();
  saveAgentState();
  process.exit(0);
});

process.on('SIGINT', () => {
  console.log('\n👋 Shutting down...');
  saveArtworkCache();
  saveArtistsDb();
  saveFeedback();
  saveAgentState();
  process.exit(0);
});
