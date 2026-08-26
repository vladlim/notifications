package emailer

type EmailMessage struct {
	To      []string
	Subject string
	Body    string
}
