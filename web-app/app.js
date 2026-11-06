import express from 'express';
const app = express();
const port = 3000;

// Middleware to parse JSON bodies (useful for APIs)
app.use(express.json());

// Define a simple route
app.get('/', (req, res) => {
  res.send('Hello World from Express ????!');
  console.log(`User headers: ${JSON.stringify(req.headers)}`);
  console.log(`User referrer: ${JSON.stringify(req.headers.referer || 'Direct')}`);
  console.log(`User IP: ${req.ip}`);
  const eventTimeIso = new Date().toUTCString();
  console.log(`Event time: ${eventTimeIso}`);
});

app.listen(port, () => {
  console.log(`Server is running at http://localhost:${port}`);
});