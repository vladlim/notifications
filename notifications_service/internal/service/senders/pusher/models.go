package pusher

type PushMessage struct {
	To        []string
	Title     string
	Body      string
	PhotoLink string
}
