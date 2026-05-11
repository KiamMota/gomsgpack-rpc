# gomsgpack-rpc

Uma implementação completa e idiomática do protocolo **MessagePack-RPC** para Go.

> Protocolo de referência: [msgpack-rpc spec](https://github.com/msgpack-rpc/msgpack-rpc/blob/master/spec.md)

---

## Por que esta biblioteca?

| Feature | `hashicorp/net-rpc-msgpackrpc` | `msgpack-rpc-go` | **gomsgpack-rpc** |
|---|---|---|---|
| Protocol msgpack-rpc completo | Parcial (usa `net/rpc`) | Sim | ✅ |
| Notifications (fire-and-forget) | ❌ | Sim | ✅ |
| Middleware chain | ❌ | ❌ | ✅ |
| Dispatcher com reflection | ❌ | ❌ | ✅ |
| Connection pool | ❌ | ❌ | ✅ |
| Async calls (Go) | Via `net/rpc` | Sim | ✅ |
| Context cancellation | ❌ | Parcial | ✅ |
| Manutenção ativa | ❌ | ❌ | ✅ |

---

## Instalação

```bash
go get github.com/gomsgpack-rpc/gomsgpack-rpc
```

---

## Início rápido

### Servidor

```go
package main

import (
    "context"
    "log"
    "github.com/gomsgpack-rpc/gomsgpack-rpc/msgpackrpc"
)

func main() {
    d := msgpackrpc.NewDispatcher()

    d.Register("math.add", func(a, b int) (int, error) {
        return a + b, nil
    })

    msgpackrpc.NewServer(d).ListenAndServe(":9000")
}
```

### Cliente

```go
package main

import (
    "context"
    "fmt"
    "github.com/gomsgpack-rpc/gomsgpack-rpc/msgpackrpc"
)

func main() {
    client, _ := msgpackrpc.Dial(":9000")
    defer client.Close()

    var result int
    client.Call(context.Background(), "math.add", &result, 3, 4)
    fmt.Println(result) // 7
}
```

---

## Protocolo

O protocolo usa arrays msgpack sobre TCP:

```
Request:       [0, msgid uint32, "method" string, [params...]]
Response:      [1, msgid uint32, error|nil,        result|nil]
Notification:  [2, "method" string, [params...]]
```

---

## Dispatcher

O `Dispatcher` é o coração da biblioteca. Ele mapeia nomes de métodos para funções Go usando reflection automático.

### Registrando handlers

```go
d := msgpackrpc.NewDispatcher()

// Parâmetros primitivos
d.Register("add", func(a, b int) (int, error) {
    return a + b, nil
})

// Com context.Context
d.Register("greet", func(ctx context.Context, name string) (string, error) {
    return "Hello, " + name, nil
})

// Sem retorno de valor
d.Register("validate", func(input string) error {
    if input == "" {
        return errors.New("empty input")
    }
    return nil
})

// Com structs
type Point struct {
    X, Y float64 `msgpack:"x,y"`
}
d.Register("distance", func(p Point) (float64, error) {
    return math.Sqrt(p.X*p.X + p.Y*p.Y), nil
})
```

### Assinaturas aceitas

```go
func(p1 T1, p2 T2, ...) (ResultType, error)  // ✅
func(p1 T1, p2 T2, ...) error                // ✅
func(ctx context.Context, p1 T1, ...) (ResultType, error)  // ✅
func(ctx context.Context, p1 T1, ...) error               // ✅
```

### Handler raw (sem reflection)

Quando você precisa de controle total sobre os parâmetros:

```go
d.RegisterRaw("custom", func(ctx context.Context, params []interface{}) (interface{}, error) {
    // params é o slice bruto decodificado pelo msgpack
    name := params[0].(string)
    return "hi " + name, nil
})
```

### Notification handlers

Notifications são mensagens sem resposta (fire-and-forget):

```go
d.RegisterNotify("event.user_login", func(ctx context.Context, params []interface{}) {
    log.Printf("login: %v", params)
})
```

### Listando métodos registrados

```go
fmt.Println(d.Methods()) // ["math.add", "string.echo", ...]
```

---

## Middleware

Middleware encapsula todos os handlers registrados no dispatcher.

```go
type MiddlewareFunc func(next HandlerFunc) HandlerFunc
```

### Usando middleware embutido

```go
d := msgpackrpc.NewDispatcher()

d.Use(
    msgpackrpc.Recovery(),                      // captura panics
    msgpackrpc.Logger(log.Default()),           // loga método + duração
    msgpackrpc.Timeout(5 * time.Second),        // deadline por chamada
)
```

### Escrevendo seu próprio middleware

```go
// Autenticação via token no contexto da conexão
func AuthMiddleware(next msgpackrpc.HandlerFunc) msgpackrpc.HandlerFunc {
    return func(ctx context.Context, params []interface{}) (interface{}, error) {
        token, ok := ctx.Value("auth_token").(string)
        if !ok || !isValid(token) {
            return nil, &msgpackrpc.RPCError{Code: 401, Message: "unauthorized"}
        }
        return next(ctx, params)
    }
}

d.Use(AuthMiddleware)
```

### Ordem de execução

```
Request → MW1 → MW2 → MW3 → Handler → MW3 → MW2 → MW1 → Response
```

`d.Use(MW1, MW2, MW3)` → MW1 é o mais externo.

---

## Servidor

```go
d := msgpackrpc.NewDispatcher()
// ... registrar handlers ...

srv := msgpackrpc.NewServer(d, msgpackrpc.ServerOptions{
    MaxConcurrent: 64,                    // limite de goroutines por conexão
    Logger:        log.Default(),
    ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
        // injetar valores no contexto de cada conexão
        return context.WithValue(ctx, "remote_addr", conn.RemoteAddr())
    },
})

// Subindo na porta 9000
srv.ListenAndServe(":9000")

// Graceful shutdown
srv.Close()
```

### Servindo uma conexão existente

Útil para TLS, Unix sockets, pipes e testes:

```go
conn, _ := net.Dial("tcp", ":9000")
srv.ServeConn(conn)
```

### One-liner para casos simples

```go
msgpackrpc.ListenAndServeFunc(":9000", map[string]interface{}{
    "add":  func(a, b int) (int, error) { return a + b, nil },
    "echo": func(s string) (string, error) { return s, nil },
})
```

---

## Cliente

### Criando um cliente

```go
// Dial cria uma nova conexão TCP
client, err := msgpackrpc.Dial(":9000")

// NewClient aceita qualquer io.ReadWriteCloser
client := msgpackrpc.NewClient(conn, msgpackrpc.ClientOptions{
    NotifyHandler: func(method string, params []interface{}) {
        fmt.Printf("server notify: %s %v\n", method, params)
    },
})
```

### Chamada síncrona

```go
var result int
err := client.Call(ctx, "math.add", &result, 3, 4)
```

O segundo argumento é um ponteiro para o tipo do retorno. Pode ser:
- `*int`, `*string`, `*float64` — tipos primitivos
- `*MyStruct` — structs com tags `msgpack`
- `*map[string]interface{}` — maps genéricos
- `nil` — quando o handler não retorna valor

### Chamada assíncrona

```go
done := make(chan *msgpackrpc.Call, 1)
var result int

client.Go("math.add", done, &result, 10, 20)

// Faça outras coisas...

call := <-done
if call.Err != nil {
    log.Fatal(call.Err)
}
fmt.Println(result) // 30
```

### Múltiplas chamadas assíncronas

```go
results := make([]int, 5)
dones := make([]chan *msgpackrpc.Call, 5)

for i := range results {
    dones[i] = make(chan *msgpackrpc.Call, 1)
    client.Go("math.add", dones[i], &results[i], i, i)
}

for i, done := range dones {
    <-done
    fmt.Printf("results[%d] = %d\n", i, results[i])
}
```

### Notification (sem resposta)

```go
err := client.Notify("event.page_view", map[string]interface{}{
    "url":  "/home",
    "user": "alice",
})
```

### Context e cancelamento

```go
ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
defer cancel()

var result string
err := client.Call(ctx, "slow.operation", &result)
// Retorna ErrTimeout se ultrapassar 3s
```

---

## Connection Pool

Para aplicações com alto volume de chamadas concorrentes:

```go
pool := msgpackrpc.NewPool(":9000", 8) // até 8 conexões idle
defer pool.Close()

// Call empresta uma conexão, usa, e devolve automaticamente
var sum int
pool.Call(ctx, "math.add", &sum, 1, 2)

// Notify também usa o pool
pool.Notify("event.click", "button_id")
```

---

## Erros

### Erros RPC estruturados

```go
// No handler:
return nil, &msgpackrpc.RPCError{
    Code:    404,
    Message: "user not found",
}

// No cliente, err.Error() retorna: "rpc error 404: user not found"
```

### Erros sentinela

```go
errors.Is(err, msgpackrpc.ErrClosed)       // conexão fechada
errors.Is(err, msgpackrpc.ErrTimeout)      // ctx cancelado
errors.Is(err, msgpackrpc.ErrMethodNotFound) // método não registrado
```

---

## Structs com msgpack

Use a tag `msgpack` para controlar a serialização:

```go
type User struct {
    ID    int    `msgpack:"id"`
    Name  string `msgpack:"name"`
    Email string `msgpack:"email,omitempty"`
}

d.Register("user.get", func(id int) (User, error) {
    return User{ID: id, Name: "Alice"}, nil
})
```

---

## Exemplo completo: chat server

```go
// server
d := msgpackrpc.NewDispatcher()

var (
    mu    sync.Mutex
    rooms = make(map[string][]string)
)

d.Register("room.join", func(ctx context.Context, room, user string) error {
    mu.Lock()
    rooms[room] = append(rooms[room], user)
    mu.Unlock()
    return nil
})

d.Register("room.list", func(room string) ([]string, error) {
    mu.Lock()
    defer mu.Unlock()
    return rooms[room], nil
})

d.RegisterNotify("room.message", func(ctx context.Context, params []interface{}) {
    room := params[0].(string)
    msg  := params[1].(string)
    log.Printf("[%s] %s", room, msg)
})

d.Use(msgpackrpc.Recovery(), msgpackrpc.Logger(log.Default()))
msgpackrpc.NewServer(d).ListenAndServe(":9000")
```

```go
// client
client, _ := msgpackrpc.Dial(":9000")

client.Call(ctx, "room.join", nil, "golang", "alice")

var members []string
client.Call(ctx, "room.list", &members, "golang")
fmt.Println(members) // [alice]

client.Notify("room.message", "golang", "hello everyone!")
```

---

## Estrutura do projeto

```
gomsgpack-rpc/
├── go.mod
├── go.sum
├── msgpackrpc/
│   ├── types.go        # Tipos do protocolo, erros sentinela
│   ├── codec.go        # Codificação/decodificação msgpack do wire protocol
│   ├── dispatcher.go   # Registro de handlers, reflection, middleware
│   ├── server.go       # Servidor TCP com goroutine pool
│   ├── client.go       # Cliente com async, notify, context
│   ├── pool.go         # Connection pool
│   ├── middleware.go   # Recovery, Logger, Timeout + helpers de contexto
│   ├── marshal.go      # Wrappers msgpack
│   └── msgpackrpc_test.go
└── examples/
    ├── server/main.go
    └── client/main.go
```

---

## Rodando os exemplos

```bash
# Terminal 1 - servidor
cd examples/server
go run main.go

# Terminal 2 - cliente
cd examples/client
go run main.go
```

## Rodando os testes

```bash
go test ./msgpackrpc/... -v -race
```

---

## Dependências

| Pacote | Uso |
|---|---|
| `github.com/vmihailenco/msgpack/v5` | Codificação msgpack |

---

## Licença

MIT
