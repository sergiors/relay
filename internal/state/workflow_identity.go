package state

import "strconv"

// WorkflowEventTriggerIdentity composes one logical event delivery with the
// effective event-rule identity into the canonical workflow trigger identity.
//
// The logical delivery identity is (source stream, consumer group, message ID),
// the same tuple stream state uses. ruleIdentity is the stable effective rule
// identity from app.EventRule.InvocationIdentity; it identifies the rule, not
// the event, and is never sufficient on its own. The app is the execution's
// separate deduplication key, so it is not repeated here.
//
// The encoding length-frames every component, making it injective: distinct
// tuples can never alias even when a component contains the separators. The
// "event:v1:" prefix distinguishes this composition from schedule and manual
// identities.
func WorkflowEventTriggerIdentity(sourceStream, group, messageID, ruleIdentity string) string {
	return "event:v1:" +
		frameIdentityComponent(sourceStream) +
		frameIdentityComponent(group) +
		frameIdentityComponent(messageID) +
		frameIdentityComponent(ruleIdentity)
}

func frameIdentityComponent(value string) string {
	return strconv.Itoa(len(value)) + ":" + value
}
