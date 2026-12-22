package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	boardTimeLayout = "2006-01-02 15:04:05"
	maxBoardBytes   = 32 << 20
	maxPostBytes    = 2 << 20
)

// BoardMessage matches agy's native filestore board.jsonl record schema.
type BoardMessage struct {
	Seq       int64  `json:"seq"`
	Agent     string `json:"agent"`
	Text      string `json:"text"`
	Time      string `json:"time"`
	Kind      string `json:"kind,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Channel   string `json:"channel,omitempty"`
}

// MemberSnapshot is the typed view of a member entry in agy's members.json.
type MemberSnapshot struct {
	Name               string `json:"name"`
	ConversationID     string `json:"conversation_id"`
	Role               string `json:"role"`
	AddedBy            string `json:"added_by,omitempty"`
	DesiredState       string `json:"desired_state,omitempty"`
	DesiredModel       string `json:"desired_model,omitempty"`
	AppliedModel       string `json:"applied_model,omitempty"`
	Model              string `json:"model,omitempty"`
	WorkspaceMode      string `json:"workspace_mode,omitempty"`
	Phase              string `json:"phase,omitempty"`
	WakeMode           string `json:"wake_mode,omitempty"`
	WaitSince          int64  `json:"wait_since"`
	LastReadSeq        int64  `json:"last_read_seq"`
	LastNudgedSeq      int64  `json:"last_nudged_seq"`
	LastParkBlockedSeq int64  `json:"last_park_blocked_seq"`
	Killed             bool   `json:"killed"`
}

func (m MemberSnapshot) IsKilled() bool {
	return m.Killed || m.DesiredState == "KILLED" || m.Phase == "KILLED"
}

// IsCodexMember reports whether a swarm roster name is backed by Codex CLI.
func IsCodexMember(name string) bool {
	return name == "codex" || strings.HasPrefix(name, "codex-")
}

// isNameRune matches agy's worker name character set: [a-zA-Z0-9_-].
// Keeping it ASCII ensures CJK prose like "请@codex检查" matches cleanly while
// still rejecting emails (user@codex) and longer identifiers (@codex2, @codex_dev).
func isNameRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-'
}

// copyGroupPrefix extracts "<prefix>" from "<prefix>-<digits>" (e.g., "codex-1" -> "codex").
func copyGroupPrefix(name string) (string, bool) {
	i := strings.LastIndexByte(name, '-')
	if i <= 0 || i == len(name)-1 {
		return "", false
	}
	for j := i + 1; j < len(name); j++ {
		if name[j] < '0' || name[j] > '9' {
			return "", false
		}
	}
	return name[:i], true
}

// MatchesMention implements agy's native @mention semantics:
// case-insensitive @<name>, @all, or @<prefix> for "<prefix>-<digits>" members,
// bounded by non-name runes and rejecting email-like or doubled "@@" prefixes.
func MatchesMention(text, memberName string) bool {
	if memberName == "" || text == "" {
		return false
	}
	prefix, hasGroup := copyGroupPrefix(memberName)
	for i := 0; i < len(text); {
		if text[i] != '@' {
			_, w := utf8.DecodeRuneInString(text[i:])
			i += w
			continue
		}
		if i > 0 {
			prev, _ := utf8.DecodeLastRuneInString(text[:i])
			if isNameRune(prev) || prev == '@' || prev == '.' {
				i++
				continue
			}
		}
		start := i + 1
		end := start
		for end < len(text) {
			r, w := utf8.DecodeRuneInString(text[end:])
			if !isNameRune(r) {
				break
			}
			end += w
		}
		if end > start {
			tok := text[start:end]
			if strings.EqualFold(tok, "all") || strings.EqualFold(tok, memberName) || (hasGroup && strings.EqualFold(tok, prefix)) {
				return true
			}
		}
		i = end
	}
	return false
}

// BoardStore is a lightweight, thread-safe Go state machine synchronized with
// the active agy session's native swarm directory (.system_generated/swarm).
type BoardStore struct {
	// Serialize snapshot publication, including concurrent refreshes from hooks.
	ioMu     sync.Mutex
	mu       sync.RWMutex
	dir      string
	title    string
	messages []BoardMessage
	members  map[string]MemberSnapshot
	byCID    map[string]string
}

func NewBoardStore() *BoardStore {
	return &BoardStore{
		members: map[string]MemberSnapshot{},
		byCID:   map[string]string{},
	}
}

// Bind points the store at the verified coordinator's native swarm directory.
func (s *BoardStore) Bind(swarmDir string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dir = swarmDir
}

func (s *BoardStore) Dir() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.dir
}

// Refresh reloads board.jsonl and members.json from disk with bounded retries
// to tolerate concurrent atomic renames by agy's filestore.
func (s *BoardStore) Refresh() error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	return s.refresh()
}

func (s *BoardStore) refresh() error {
	s.mu.RLock()
	dir := s.dir
	s.mu.RUnlock()
	if dir == "" {
		return nil
	}

	var msgs []BoardMessage
	var title string
	var members map[string]MemberSnapshot
	var lastErr error

	for attempt := range 5 {
		if attempt > 0 {
			time.Sleep(time.Duration(15<<uint(attempt-1)) * time.Millisecond)
		}
		var err error
		msgs, err = readBoardFile(filepath.Join(dir, "board.jsonl"))
		if err != nil {
			lastErr = err
			continue
		}
		title, members, err = readMembersFile(filepath.Join(dir, "members.json"))
		if err != nil {
			lastErr = err
			continue
		}
		lastErr = nil
		break
	}
	if lastErr != nil {
		return lastErr
	}

	byCID := make(map[string]string, len(members))
	for name, m := range members {
		if m.ConversationID != "" {
			byCID[m.ConversationID] = name
		}
	}

	s.mu.Lock()
	s.title = title
	s.messages = msgs
	s.members = members
	s.byCID = byCID
	s.mu.Unlock()
	return nil
}

func readBoardFile(path string) ([]BoardMessage, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBoardBytes))
	if err != nil {
		return nil, err
	}
	if len(raw) >= maxBoardBytes {
		return nil, errors.New("board.jsonl exceeds 32 MiB")
	}
	var msgs []BoardMessage
	for line := range bytes.Lines(raw) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var m BoardMessage
		if err := json.Unmarshal(trimmed, &m); err != nil {
			return nil, fmt.Errorf("parse board.jsonl: %w", err)
		}
		msgs = append(msgs, m)
	}
	return msgs, nil
}

func readMembersFile(path string) (string, map[string]MemberSnapshot, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", map[string]MemberSnapshot{}, nil
		}
		return "", nil, err
	}
	var file struct {
		Title   string                    `json:"title"`
		Members map[string]MemberSnapshot `json:"members"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		return "", nil, fmt.Errorf("parse members.json: %w", err)
	}
	if file.Members == nil {
		file.Members = map[string]MemberSnapshot{}
	}
	for name, m := range file.Members {
		m.Name = name
		file.Members[name] = m
	}
	return file.Title, file.Members, nil
}

func (s *BoardStore) Head() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var head int64
	for _, m := range s.messages {
		if m.Seq > head {
			head = m.Seq
		}
	}
	return head
}

func (s *BoardStore) Title() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.title
}

func (s *BoardStore) RoleOf(cid string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	name, ok := s.byCID[cid]
	return name, ok
}

func (s *BoardStore) Member(name string) (MemberSnapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.members[name]
	return m, ok
}

func (s *BoardStore) Members() map[string]MemberSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]MemberSnapshot, len(s.members))
	for k, v := range s.members {
		out[k] = v
	}
	return out
}

func (s *BoardStore) Messages() []BoardMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]BoardMessage, len(s.messages))
	copy(out, s.messages)
	return out
}

// ReadFor returns messages matching native read_board semantics, appending any
// pending local outbox messages for the calling agent as projected entries so
// same-turn read_board calls stay self-consistent.
func (s *BoardStore) ReadFor(agent string, since int64, limit int, seqs []int64, pendingOutbox []string) ([]BoardMessage, int64) {
	s.mu.RLock()
	all := make([]BoardMessage, len(s.messages), len(s.messages)+len(pendingOutbox))
	copy(all, s.messages)
	s.mu.RUnlock()

	var head int64
	for _, m := range all {
		if m.Seq > head {
			head = m.Seq
		}
	}
	nowStr := time.Now().Format(boardTimeLayout)
	for _, text := range pendingOutbox {
		head++
		all = append(all, BoardMessage{
			Seq:   head,
			Agent: agent,
			Text:  text,
			Time:  nowStr,
		})
	}

	if len(seqs) > 0 {
		want := make(map[int64]bool, len(seqs))
		for _, q := range seqs {
			want[q] = true
		}
		var out []BoardMessage
		for _, m := range all {
			if want[m.Seq] {
				out = append(out, m)
			}
		}
		if out == nil {
			out = []BoardMessage{}
		}
		return out, head
	}

	if limit <= 0 {
		limit = 20
	}
	var out []BoardMessage
	for _, m := range all {
		if m.Seq > since {
			out = append(out, m)
			if len(out) >= limit {
				break
			}
		}
	}
	if out == nil {
		out = []BoardMessage{}
	}
	return out, head
}

// UnreadMention returns the latest unread non-brief message seq mentioning memberName.
func (s *BoardStore) UnreadMention(memberName string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.members[memberName]
	if !ok || m.IsKilled() {
		return 0
	}
	var latest int64
	for _, msg := range s.messages {
		if msg.Seq <= m.LastReadSeq || msg.Kind == "brief" || msg.Agent == memberName {
			continue
		}
		if MatchesMention(msg.Text, memberName) && msg.Seq > latest {
			latest = msg.Seq
		}
	}
	return latest
}

// MentionedCodexSince returns new non-brief messages strictly after sinceSeq
// that mention any active Codex worker (excluding self-posts).
func (s *BoardStore) MentionedCodexSince(sinceSeq int64) map[string][]BoardMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := map[string][]BoardMessage{}
	for _, msg := range s.messages {
		if msg.Seq <= sinceSeq || msg.Kind == "brief" {
			continue
		}
		for name, m := range s.members {
			if !IsCodexMember(name) || m.IsKilled() || msg.Agent == name {
				continue
			}
			if MatchesMention(msg.Text, name) {
				result[name] = append(result[name], msg)
			}
		}
	}
	return result
}

// SyncMember safely updates a member's model labels and/or last_read_seq in
// members.json while preserving every other field written by agy.
func (s *BoardStore) SyncMember(name, modelLabel string, minLastReadSeq int64) error {
	member, _ := s.Member(name)
	return s.syncMember(name, member.ConversationID, modelLabel, minLastReadSeq)
}

func (s *BoardStore) syncMember(name, cid, modelLabel string, minLastReadSeq int64) error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	dir := s.Dir()
	if dir == "" {
		return nil
	}
	var lastErr error
	for attempt := range 5 {
		if attempt > 0 {
			time.Sleep(time.Duration(15<<uint(attempt-1)) * time.Millisecond)
		}
		if err := syncMemberOnce(dir, name, cid, modelLabel, minLastReadSeq); err != nil {
			lastErr = err
			continue
		}
		return s.refresh()
	}
	return lastErr
}

// All bridge processes lock the stable directory, not the replaceable JSON inode.
// Native agy may replace the snapshot without taking our lock, so revalidate the
// source just before committing, retrying a patch against the newer version.
func syncMemberOnce(dir, name, cid, modelLabel string, minLastReadSeq int64) error {
	lock, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()

	raw, err := root.ReadFile("members.json")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var doc map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("trailing data in members.json")
	}
	members, ok := doc["members"].(map[string]any)
	if !ok {
		return nil
	}
	rec, ok := members[name].(map[string]any)
	if !ok {
		return nil
	}

	if cid != "" && rec["conversation_id"] != cid {
		return errors.New("swarm member changed")
	}
	if rec["killed"] == true || rec["desired_state"] == "KILLED" || rec["phase"] == "KILLED" {
		return nil
	}
	changed := false
	// agy displays model in the roster. desired_model and applied_model
	// are native routing fields and must keep the real Gemini relay ID.
	if modelLabel != "" && rec["model"] != modelLabel {
		rec["model"] = modelLabel
		changed = true
	}
	if minLastReadSeq > 0 {
		cur, _ := toInt64(rec["last_read_seq"])
		if minLastReadSeq > cur {
			rec["last_read_seq"] = minLastReadSeq
			changed = true
		}
	}
	if !changed {
		return nil
	}

	encoded, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	tmp := ".agycx-m-" + randHex(8)
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, werr := f.Write(encoded)
	cerr := f.Close()
	if err := errors.Join(werr, cerr); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	current, err := root.ReadFile("members.json")
	if err != nil || !bytes.Equal(current, raw) {
		_ = root.Remove(tmp)
		return errors.New("concurrent native roster update")
	}
	if err := root.Rename(tmp, "members.json"); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	return nil
}

// AppendFallback directly appends a message to board.jsonl using agy's exact
// filestore record format. Only used as a safety fallback if the native
// post_message relay fails after retries.
func (s *BoardStore) AppendFallback(agent, text string) (BoardMessage, error) {
	s.mu.RLock()
	dir := s.dir
	s.mu.RUnlock()
	if dir == "" {
		return BoardMessage{}, errors.New("board directory not bound")
	}
	if err := s.Refresh(); err != nil {
		return BoardMessage{}, err
	}
	msg := BoardMessage{
		Seq:       s.Head() + 1,
		Agent:     agent,
		Text:      text,
		Time:      time.Now().Format(boardTimeLayout),
		RequestID: newUUIDv4(),
	}
	line, err := json.Marshal(msg)
	if err != nil {
		return BoardMessage{}, err
	}
	line = append(line, '\n')

	root, err := os.OpenRoot(dir)
	if err != nil {
		return BoardMessage{}, err
	}
	defer root.Close()
	f, err := root.OpenFile("board.jsonl", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return BoardMessage{}, err
	}
	_, werr := f.Write(line)
	cerr := f.Close()
	if err := errors.Join(werr, cerr); err != nil {
		return BoardMessage{}, err
	}
	_ = s.Refresh()
	return msg, nil
}

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		if n < 0 || n > 9007199254740991 || math.Trunc(n) != n {
			return 0, false
		}
		return int64(n), true
	case int64:
		if n < 0 {
			return 0, false
		}
		return n, true
	case int:
		if n < 0 {
			return 0, false
		}
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		if err != nil || i < 0 {
			return 0, false
		}
		return i, true
	default:
		return 0, false
	}
}
