# BÀI 2: ĐỌC HIỂU & DÒ LỖI — ENDPOINT STREAM “GIẢ SSE”

## 1. Phân tích đoạn mã ban đầu

Đoạn Controller được cung cấp:

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

Nhìn qua, đoạn mã đã sử dụng `Flux<String>` và phương thức `chatModel.stream()`, nên có vẻ như dữ liệu đang được stream.

Tuy nhiên, endpoint trên chưa được cấu hình đầy đủ để hoạt động như một SSE endpoint thực thụ.

### Lỗi cốt lõi

Lỗi quan trọng nhất nằm ở annotation:

```java
@GetMapping("/api/v1/ai/stream")
```

Endpoint chưa khai báo:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

Do đó, HTTP response không được xác định rõ là luồng dữ liệu SSE có Content-Type:

```text
text/event-stream
```

Trong Spring WebFlux, `Flux` cho biết dữ liệu có thể được phát ra theo nhiều phần theo thời gian, nhưng chỉ sử dụng `Flux<String>` không có nghĩa client chắc chắn sẽ xử lý response dưới dạng Server-Sent Events.

Endpoint nên được khai báo:

```java
@GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
```

Khi đó Spring hiểu rằng mỗi phần tử được phát ra từ `Flux` cần được gửi xuống client theo cơ chế streaming SSE thay vì được xử lý giống một response thông thường.

Ngoài ra, đoạn:

```java
response.getResult().getOutput().getText()
```

cũng có nguy cơ gặp vấn đề nếu một chunk do mô hình trả về không chứa nội dung hoặc một thành phần trung gian bị `null`.

Vì vậy, khi triển khai thực tế nên kiểm tra và loại bỏ các chunk rỗng trước khi gửi cho client.

---

## 2. Vì sao `Flux<String>` chưa đủ để đảm bảo SSE?

`Flux` là một kiểu dữ liệu reactive của Project Reactor.

Khác với một giá trị đơn như:

```java
String
```

hoặc:

```java
ChatResponse
```

`Flux<T>` có thể phát ra nhiều phần tử theo thời gian:

```text
chunk 1
chunk 2
chunk 3
chunk 4
...
```

Trong trường hợp LLM streaming, mô hình có thể trả kết quả thành các phần nhỏ.

Ví dụ câu trả lời đầy đủ:

```text
Quy trình thông quan gồm 4 bước chính.
```

Có thể được model phát thành:

```text
"Quy trình"
" thông quan"
" gồm"
" 4 bước"
" chính."
```

Spring AI cung cấp API streaming dưới dạng Reactive `Flux`, vì vậy `stream(Prompt)` có thể trả về một `Flux<ChatResponse>` và phát các response chunk khi chúng được mô hình tạo ra.

Tuy nhiên:

```java
Flux<String>
```

chỉ mô tả rằng server có một publisher có khả năng phát nhiều giá trị.

Để truyền các giá trị đó xuống browser theo giao thức SSE, HTTP response phải được xác định với media type:

```text
text/event-stream
```

Vì vậy, Spring WebFlux cho phép endpoint khai báo:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

---

## 3. Cơ chế hoạt động của Server-Sent Events

Server-Sent Events là cơ chế cho phép server duy trì một kết nối HTTP mở và liên tục gửi dữ liệu từ server xuống client.

Luồng hoạt động có thể mô tả như sau:

```text
Client
   |
   | GET /api/v1/ai/stream?message=...
   |
   v
Spring WebFlux Controller
   |
   | gọi chatModel.stream(...)
   |
   v
LLM
   |
   | chunk 1
   v
Flux<ChatResponse>
   |
   | map()
   v
Flux<String>
   |
   | SSE
   v
Client nhận chunk 1

LLM
   |
   | chunk 2
   v
Flux
   |
   | SSE
   v
Client nhận chunk 2

...

LLM hoàn thành
   |
   v
Flux complete
   |
   v
Kết nối SSE kết thúc
```

Spring WebFlux được xây dựng theo reactive programming model và hỗ trợ non-blocking I/O cùng Reactive Streams.

Điểm quan trọng là server không cần phải chờ toàn bộ câu trả lời của AI hoàn thành mới tạo HTTP response.

Ví dụ AI mất tổng cộng 20 giây để sinh câu trả lời.

Nếu không streaming đúng cách:

```text
0s --------------------------- 20s
             chờ
                                |
                                v
                    toàn bộ câu trả lời
```

Người dùng phải đợi khoảng 20 giây rồi mới nhìn thấy toàn bộ nội dung.

Nếu SSE hoạt động đúng:

```text
0s    2s    4s    6s    8s    ...   20s
      |     |     |     |             |
      v     v     v     v             v
    chunk chunk chunk chunk       chunk cuối
```

Client có thể hiển thị nội dung ngay khi từng chunk được server gửi xuống.

---

## 4. Tại sao đoạn code ban đầu có thể làm client phải chờ?

Đoạn ban đầu:

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

có hai điểm đáng chú ý.

### 4.1. Không khai báo `text/event-stream`

Đây là lỗi cấu hình chính.

Endpoint chưa có:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

Vì vậy client không được bảo đảm nhận response dưới dạng SSE.

Khi sử dụng `Flux` để phát dữ liệu SSE mà không dùng trực tiếp `ServerSentEvent`, Spring yêu cầu media type `text/event-stream` phải được request hoặc khai báo tại mapping.

Do đó nên sửa thành:

```java
@GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
```

---

### 4.2. Chưa xử lý chunk rỗng hoặc null

Dòng:

```java
.map(response -> response.getResult().getOutput().getText())
```

giả định mọi `ChatResponse` đều có đầy đủ:

```text
response
 └── result
      └── output
           └── text
```

Trong streaming thực tế, có thể xuất hiện chunk không chứa text có ích.

Nếu không kiểm tra, ứng dụng có thể:

* Phát các event rỗng.
* Xuất hiện lỗi `NullPointerException`.
* Làm stream bị kết thúc bất ngờ.

Vì vậy nên kiểm tra dữ liệu trước khi gửi.

---

## 5. Controller sau khi sửa

Một phiên bản Controller đơn giản và phù hợp với yêu cầu bài tập:

```java
package com.rlogistics.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/v1/ai")
public class AiController {

    private final ChatModel chatModel;

    public AiController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
            value = "/stream",
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<String> getStreamResponse(
            @RequestParam String message
    ) {

        return chatModel.stream(new Prompt(message))
                .map(response -> {
                    if (response == null
                            || response.getResult() == null
                            || response.getResult().getOutput() == null
                            || response.getResult().getOutput().getText() == null) {
                        return "";
                    }

                    return response.getResult()
                            .getOutput()
                            .getText();
                })
                .filter(text -> !text.isBlank());
    }
}
```

Trong đó:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

là phần quan trọng để endpoint trả dữ liệu dưới dạng SSE.

`chatModel.stream(...)` tạo ra luồng các `ChatResponse` theo thời gian.

Đoạn:

```java
.map(...)
```

chuyển từng `ChatResponse` thành phần text tương ứng.

Đoạn:

```java
.filter(text -> !text.isBlank())
```

loại bỏ các chunk rỗng trước khi gửi cho client.

---

## 6. Phiên bản sử dụng `ServerSentEvent`

Ngoài việc trả về:

```java
Flux<String>
```

Spring WebFlux còn hỗ trợ kiểu:

```java
ServerSentEvent<T>
```

Kiểu này giúp biểu diễn rõ ràng mỗi phần tử là một SSE event.

Controller có thể viết:

```java
package com.rlogistics.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/v1/ai")
public class AiController {

    private final ChatModel chatModel;

    public AiController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
            value = "/stream",
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<ServerSentEvent<String>> getStreamResponse(
            @RequestParam String message
    ) {

        return chatModel.stream(new Prompt(message))
                .map(response -> {
                    if (response == null
                            || response.getResult() == null
                            || response.getResult().getOutput() == null) {
                        return "";
                    }

                    String text = response.getResult()
                            .getOutput()
                            .getText();

                    return text == null ? "" : text;
                })
                .filter(text -> !text.isBlank())
                .map(text -> ServerSentEvent.<String>builder()
                        .data(text)
                        .build());
    }
}
```

Phiên bản này thể hiện rõ hơn rằng từng chunk được gửi cho client dưới dạng một SSE event.

Mỗi event về mặt giao thức có dạng tương tự:

```text
data:Quy trình

data: thông quan

data: gồm

data: 4 bước

```

Client không cần đợi câu trả lời đầy đủ mà có thể xử lý từng event ngay khi nhận được.

---

## 7. Cách client nhận dữ liệu SSE

Ví dụ client JavaScript:

```javascript
const message = encodeURIComponent(
    "Quy trình thông quan hàng hóa gồm những bước nào?"
);

const eventSource = new EventSource(
    `/api/v1/ai/stream?message=${message}`
);

eventSource.onmessage = function (event) {
    console.log(event.data);

    document.getElementById("answer").textContent += event.data;
};

eventSource.onerror = function () {
    eventSource.close();
};
```

Khi server phát từng chunk, hàm:

```javascript
eventSource.onmessage
```

được gọi liên tục.

Ví dụ:

```text
0 giây: mở connection

2 giây:
Quy trình

3 giây:
 thông quan

4 giây:
 hàng hóa

5 giây:
 gồm

...
```

Do đó giao diện có thể hiển thị câu trả lời dần dần giống các ứng dụng chatbot.

---

## 8. So sánh trước và sau khi sửa

### Code ban đầu

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

Các vấn đề:

* Không khai báo `text/event-stream`.
* Chỉ sử dụng `Flux` nhưng chưa thể hiện rõ endpoint là SSE.
* Không kiểm tra chunk null/rỗng.
* Có nguy cơ client không xử lý response theo đúng cơ chế SSE.

### Code sau khi sửa

```java
@GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
public Flux<String> getStreamResponse(@RequestParam String message) {

    return chatModel.stream(new Prompt(message))
            .map(response -> {
                if (response == null
                        || response.getResult() == null
                        || response.getResult().getOutput() == null
                        || response.getResult().getOutput().getText() == null) {
                    return "";
                }

                return response.getResult()
                        .getOutput()
                        .getText();
            })
            .filter(text -> !text.isBlank());
}
```

Điểm sửa quan trọng nhất:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

Nó khiến HTTP response sử dụng:

```text
Content-Type: text/event-stream
```

và cho phép client xử lý dữ liệu dưới dạng SSE.

---

## 9. Kết luận

Nguyên nhân cốt lõi của endpoint ban đầu là mặc dù đã sử dụng `Flux` và `chatModel.stream()`, Controller chưa khai báo response dưới dạng `text/event-stream`.

`Flux` chỉ biểu diễn một luồng dữ liệu reactive. Để sử dụng Server-Sent Events đúng chuẩn, endpoint cần khai báo:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

Spring WebFlux sau đó có thể duy trì HTTP connection và gửi từng phần tử được phát ra từ `Flux` xuống client thay vì chờ toàn bộ dữ liệu hoàn tất.

Ngoài ra, Controller nên xử lý các chunk null hoặc rỗng để tránh lỗi và hạn chế việc gửi những SSE event không có nội dung.

Phiên bản tối ưu có thể sử dụng:

```java
Flux<ServerSentEvent<String>>
```

để thể hiện rõ mỗi chunk là một SSE event. Khi kết hợp `chatModel.stream()`, WebFlux và `text/event-stream`, client có thể nhận và hiển thị từng phần câu trả lời ngay trong quá trình LLM sinh nội dung thay vì phải chờ toàn bộ câu trả lời hoàn thành.
