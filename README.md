# Bài 2: Đọc hiểu & Dò lỗi — Endpoint Stream “giả SSE”

## 1. Phân tích nguyên nhân lỗi

Đoạn code ban đầu:

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

### Lỗi cốt lõi

Đoạn code đã sử dụng `Flux<String>` và `chatModel.stream()`, nhưng **chưa khai báo endpoint trả về Server-Sent Events**.

Cụ thể, `@GetMapping` không có:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

Do đó, Spring không được chỉ rõ rằng dữ liệu phải được truyền về client theo định dạng:

```text
text/event-stream
```

Thay vì:

```java
@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
```

cần khai báo rõ:

```java
@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
```

### Vấn đề thứ hai

Cần đảm bảo mỗi chunk trả về từ `chatModel.stream()` thực sự có nội dung. Nếu:

```java
response.getResult()
```

hoặc:

```java
response.getResult().getOutput().getText()
```

bị `null`, việc `.map()` có thể gây lỗi hoặc tạo ra các event không có dữ liệu hữu ích.

Ngoài ra, chỉ trả về `Flux<String>` chưa đồng nghĩa với việc API chắc chắn hoạt động như SSE. **Media type và cơ chế streaming của WebFlux phải được cấu hình đúng.**

---

# 2. Cơ chế SSE trong Spring WebFlux

Server-Sent Events là cơ chế cho phép:

```text
Client
   │
   │ HTTP Request
   ▼
Spring WebFlux
   │
   │ Flux
   ▼
LLM Streaming
   │
   ├── chunk 1 ───────→ Client
   ├── chunk 2 ───────→ Client
   ├── chunk 3 ───────→ Client
   ├── chunk 4 ───────→ Client
   └── ...
```

Thay vì chờ LLM tạo xong toàn bộ câu trả lời:

```text
LLM xử lý 20 giây
        ↓
Response hoàn chỉnh
        ↓
Client nhận toàn bộ
```

WebFlux sử dụng `Flux` để phát ra từng phần tử khi chúng sẵn sàng:

```text
chunk 1 → gửi ngay
chunk 2 → gửi ngay
chunk 3 → gửi ngay
...
```

HTTP Response phải sử dụng:

```text
Content-Type: text/event-stream
```

Đây là Content-Type tiêu chuẩn cho SSE.

---

# 3. Vì sao `Flux<String>` chưa đủ?

`Flux` chỉ biểu diễn một **Publisher có khả năng phát nhiều phần tử theo thời gian**.

Ví dụ:

```java
Flux.just("Hello", " ", "World");
```

cho biết có nhiều dữ liệu được phát ra, nhưng chưa nói rằng HTTP response phải được client xử lý dưới dạng SSE.

Vì vậy cần kết hợp:

```java
Flux<String>
+
text/event-stream
```

Trong Spring:

```java
@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
```

Khi đó WebFlux biết rằng response là một luồng SSE và có thể flush dữ liệu xuống client theo từng event.

---

# 4. Controller sau khi sửa

Một phiên bản đơn giản và phù hợp với Spring AI:

```java
package com.rlogistics.ai.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import reactor.core.publisher.Flux;

@RestController
public class AiStreamController {

    private final ChatModel chatModel;

    public AiStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<String> getStreamResponse(
            @RequestParam String message) {

        return chatModel.stream(new Prompt(message))
                .map(response ->
                        response.getResult()
                                .getOutput()
                                .getText()
                )
                .filter(text ->
                        text != null && !text.isBlank()
                );
    }
}
```

Ở đây:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

là phần quan trọng để endpoint được khai báo là SSE.

`filter()` giúp loại bỏ những chunk không có nội dung:

```java
.filter(text -> text != null && !text.isBlank())
```

---

# 5. Phiên bản sử dụng `ServerSentEvent`

Có thể biểu diễn SSE rõ ràng hơn bằng `ServerSentEvent<String>`:

```java
package com.rlogistics.ai.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import reactor.core.publisher.Flux;

@RestController
public class AiStreamController {

    private final ChatModel chatModel;

    public AiStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<ServerSentEvent<String>> getStreamResponse(
            @RequestParam String message) {

        return chatModel.stream(new Prompt(message))
                .map(response ->
                        response.getResult()
                                .getOutput()
                                .getText()
                )
                .filter(text ->
                        text != null && !text.isBlank()
                )
                .map(text ->
                        ServerSentEvent.<String>builder()
                                .data(text)
                                .build()
                );
    }
}
```

Cách này thể hiện rõ mỗi chunk là một **SSE event**.

Client có thể nhận dữ liệu lần lượt:

```text
data: Theo

data: quy

data: định

data: của

data: R-Logistics
```

thay vì phải chờ:

```text
data: Theo quy định của R-Logistics ...
```

cho đến khi LLM hoàn thành toàn bộ.

---

# 6. Luồng hoạt động sau khi sửa

```text
                Client
                  │
                  │ GET /api/v1/ai/stream
                  ▼
        ┌─────────────────────┐
        │ Spring WebFlux      │
        │ Content-Type:       │
        │ text/event-stream   │
        └──────────┬──────────┘
                   │
                   ▼
             ChatModel.stream()
                   │
          ┌────────┼────────┐
          ▼        ▼        ▼
       Chunk 1  Chunk 2  Chunk 3 ...
          │        │        │
          ▼        ▼        ▼
       SSE event SSE event SSE event
          │        │        │
          └────────┼────────┘
                   ▼
                 Client
```

WebFlux không cần đợi toàn bộ `Flux` hoàn thành mới trả response. Nó có thể **publish và flush từng phần tử** khi dữ liệu được phát ra.

---

# 7. Lưu ý quan trọng về “blocking”

Không nên hiểu rằng chỉ cần thêm:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

là mọi trường hợp chắc chắn stream được.

Cần phân biệt:

**SSE transport:**

```text
Flux + text/event-stream
```

và **LLM thực sự sinh token/chunk theo streaming:**

```text
chatModel.stream(...)
```

Nếu phía dưới thực tế sử dụng một API/model không hỗ trợ streaming hoặc một đoạn code blocking để chờ toàn bộ response, thì SSE cũng không thể biến một response hoàn chỉnh thành token stream thực sự.

Vì vậy, để streaming đúng cần cả hai:

```text
LLM Streaming
       +
Reactive Flux
       +
text/event-stream
       ↓
True SSE Streaming
```

## Kết luận

Nguyên nhân chính trong đoạn Controller là **endpoint chưa khai báo rõ `MediaType.TEXT_EVENT_STREAM_VALUE` và chưa xử lý an toàn các chunk rỗng/null**.

Cấu hình cốt lõi cần có là:

```java
@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
public Flux<String> getStreamResponse(
        @RequestParam String message) {

    return chatModel.stream(new Prompt(message))
            .map(response ->
                    response.getResult()
                            .getOutput()
                            .getText()
            )
            .filter(text ->
                    text != null && !text.isBlank()
            );
}
```

Nhờ `Flux` của WebFlux kết hợp với `text/event-stream`, client có thể nhận từng chunk ngay khi LLM sinh ra, thay vì phải chờ toàn bộ câu trả lời 15–20 giây rồi mới nhận một lần.
