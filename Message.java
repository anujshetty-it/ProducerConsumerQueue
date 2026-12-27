/** Represents one message passed from a producer to a consumer. */
public final class Message {
    private final int id;
    private final String content;
    private final boolean poisonPill;

    public Message(int id, String content) {
        this(id, content, false);
    }

    private Message(int id, String content, boolean poisonPill) {
        this.id = id;
        this.content = content;
        this.poisonPill = poisonPill;
    }

    /** Special message used to tell a consumer to stop. */
    public static Message poisonPill() {
        return new Message(-1, "STOP", true);
    }

    public int getId() {
        return id;
    }

    public String getContent() {
        return content;
    }

    public boolean isPoisonPill() {
        return poisonPill;
    }

    @Override
    public String toString() {
        return "Message-" + id + " [" + content + "]";
    }
}
