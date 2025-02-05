### THE WHAT

When I was working for AOL, in its best years at the peak we had up to 10,000,000 simultaneously logged users.
So, how could we sustain such a load? By employing absolutely asynchronous architecture: server would "send and forget" messages.
If reply (in a very broad sense, could have been coming from any other server eventually) was needed, it would trigger 
a callback in the server that sent the initial message. And some context pertinent to the initial outgoing message stored in some cache
would be passed to that callback along with the reply msg body.
It was what today is called a framework. 

This asynchronous approach especially paid off with Databases. 
Had AOL used the typical - mesh of synchronous servers to databases connections - approach, 
users login alone would have brought the databases down.

So, how it was implemented? The database farm was fronted by a server called ADBSwitcher, which stands for
Asynchronous Database Switcher. The details of it can be found in [this AOL patent](https://patentimages.storage.googleapis.com/32/02/e0/89908c309258b2/US6292800.pdf),
which has luckily expired. But in the nutshell:
- a server would send a msg with a request for a DB operation to the ADBSwitcher
- ADBSwitcher has several queues of different priority where he puts the incoming SQL
- When its time comes, that SQL is read from the queue and sent to DB for execution
- The results are sent back to the server that initiated the request.

There may be a wide range of implementations here. AOL used direct server-to-ADBSwitcher tcp connections but
today a message broker can be used in both direction. An interesting organizational tidbit:
At AOL, everything database was handled by DBAs. The regular developers didn't even know how SQL they initiate looked.
When a developer needed some DB functionality, he'd come to DBAs and it was them who would design schema and choose
how to accomplish the developer's need. So, all the developer/its server knew was some kind of a moniker, an id, a command
he would send to ADBSwitcher with some parameters. And he would have no idea whether some SQL was generated on the fly
or some DB stored procedure would be invoked. Again, it was totally up to DBAs how to implement it, unlike how people
do it today when they use ORMs and don't even see the SQLs produced. Which pegs the DB. And as a DevOps/SRE
engineer I had to spend at least 25% of my time chasing these issues. Yeah, it is my pet peeve.

So, I will try to implement the concept of ADBSwither, along with the client library in Go. Go routines seem perfect 
for what it needs, it seems to me.

### High Level Design and Architecture

Let's try to define software components and then start with specing out the interfaces.

#### Client
- We will write a wrapper around the https://pkg.go.dev/database package exposing familiar interface. 
My gut feeling tells me that < 10 calls should be enough. Let's try to sketch necessary calls

from the https://pkg.go.dev/database/sql package
```bash
type Rows interface {
  Close() error
  ColumnTypes() ([]*ColumnType, error)
  Columns() ([]string, error)
  Next() bool
  Scan(dest ...any) 
}

- There will be an API call from this wrapper library that "executes" an SQL. It's signature should look something like this:

db.Query(sql string, callback func(r Rows) errpr)
```
- a call from this wrapper library that executes SQL would assign a unique ID to the statement and send ID+SQL as a message to the ADBSwitcher
- when the client reads the response (from a message broker) it recognizes that ID, parses types and values encoded in the reply message,
  instantiates a type implementing the Rows interface and calls the specified callback 
- from the implementation angle, a go routine will be reading from the message broker and will spawn a go routine with the callback
- seems like starting with encoding/serialization/deserialization of arbitrary SQL query results is the right thing to do
  https://cs.opensource.google/go/go/+/master:src/database/sql/convert.go;l=230;drc=ce7ea0a6a529ce91327900e29afc3abd620030b4;bpv=0;bpt=1
- we will start with "encoding/gob" serialization


