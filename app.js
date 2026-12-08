
// express server for RAG project 1

require("dotenv").config();

const expressRag1Server = require('express');
const port = 9000;
const cors = require('cors');
const server = new expressRag1Server;
const {google} = require('@ai-sdk/google');
const {embed, generateText, streamText} = require('ai');

const googleKey = process.env.GOOGLE_GENERATIVE_AI_API_KEY;

const multer = require('multer');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');

// mongo connection 
const mongoose = require('mongoose');
const console = require("console");
const dbUrl = "mongodb+srv://pdmsajith_db_user:3yebM6MwOBPpDV1n@rag-cluster.u5mvl1d.mongodb.net";

server.use( cors());
server.use(expressRag1Server.json());


// mongoose.connect(dbUrl, {
//   dbName: 'LaserDB'
// }).then(
// ()=> {
//   const laserCollection = mongoose.connection.collection("laserData");

//   console.log("Collection accessed:", laserCollection);
   
// }
// ).catch( (err)=> {
//   console.log( err, 'failed to connet mongodb')
// }

// )


console.log(
  "Google API key loaded:",
  !!process.env.GOOGLE_GENERATIVE_AI_API_KEY
);

// 1. Initial database connection
async function connectDB() {
  try {
    await mongoose.connect(dbUrl, {
      dbName: "LaserDB"
    });

    console.log("MongoDB connected successfully");
  } catch (error) {
    console.error("MongoDB connection failed:", error);
   
  }
}

// schema pdf input

const documentSchema = new mongoose.Schema(
  {
    projectId: {
      type: String,
      required: true,
      index: true
    },

    
    fileName: {
      type: String,
      required: false
    },

    mimeType: {
      type: String,
      required: false
    },

    fileSize: {
      type: Number,
      required: false
    },

    
  },
  {
    timestamps: true
  }
);


// schema laser welding

const laserDataSchema = new mongoose.Schema(
  {
    weldingDataChunk: {
      type: String,
      required: true
    },

    dataChunkIndex: {
      type: Number,
      required: true
    },

    embedding: {
      type: [Number],
      required: true
    }
  },
  {
    timestamps: true,
   
  }
);

// Create model ( modelName, schemaName, collectionName)
const LaserData = mongoose.model("LaserData", laserDataSchema, 'laserData');


async function createVectorIndex() {
  try {
    const laserdb = mongoose.connection.db;

    // Access existing collection
    const laserCollection = laserdb.collection("laserData");

    // Define vector index
    const vectorIndex = {
      name: "laser_vector_index",
      type: "vectorSearch",
      definition: {
        fields: [
          {
            type: "vector",
            path: "embedding",
            numDimensions: 1536,
            similarity: "cosine"
          }
        ]
      }
    };

    // Create vector index
    const result = await laserCollection.createSearchIndex(
      vectorIndex
    );

    console.log("Vector index creation initiated:", result);

  } catch (error) {
    console.error("Vector index creation failed:", error);
  }
}



const uploadDir = path.join(__dirname, '../uploadedFiles');

server.get(
    '/', (req, res)=> {
        res.send( 'port 9000 is listening with data');
    }
)

// text receival

server.post("/laserdata", async(req, res) => {
  const { laserDataText, projectId } = req.body;

  console.log("Received welding data:", laserDataText, projectId );
  await processTextData( laserDataText);
  res.status(200).json({
    success: true,
    message: "Welding data received successfully"
  });
});

server.post("/ask", async (req, res) => {

  try {
    const { userQuery , projectId } = req.body;
     console.log("Received User Query:", userQuery , projectId);
      // 1. Convert user question into a vector
    const queryVector = await getEmbedding(userQuery);

   
  
     // 2. Run MongoDB Atlas Vector Search
    const pipeline = [
      {
        $vectorSearch: {
          index: 'laser_vector_index',
          path: 'embedding',
          queryVector: queryVector,
          numCandidates: 50, // Number of nearest neighbors to consider
          limit: 5           // Top 3 most relevant chunks to return
        }
      },
      {
        $project: {
          _id: 0,
          weldingDataChunk: 1,       
         
        }
      }
    ];

     const laserdb = mongoose.connection.db;

    // Access existing collection
    const laserCollection = laserdb.collection("laserData");


    const relevantDocs = await laserCollection.aggregate(pipeline).toArray();

    // STEP 3: Check retrieved documents
    // if (relevantDocs.length === 0) {
    //   return res.json({
    //     answer: "I couldn't find relevant information in your uploaded documents."
    //   });
    // }

    if (relevantDocs.length === 0) {
       res.write( "I couldn't find relevant information in your uploaded documents.")
    }

    // STEP 4: Prepare context from retrieved chunks
    const context = relevantDocs
      .map((doc, index) => {
        return `
        Document ${index + 1}:
        ${doc.weldingDataChunk}
        Relevance Score: ${doc.score}
        `;
      })
      .join("\n\n");

      // STEP 5: Send context + user question to Gemini
    const result = await streamText({
      model: google("gemini-3.5-flash"),

      system: `
        You are an expert assistant specializing in laser welding.

        Your task is to answer questions using the retrieved document context.

        Instructions:

        1. Provide clear, grammatically correct answers.
        2. Convert incomplete or fragmented information into readable sentences
          only when the meaning is supported by the context.
        3. Remove duplicated information.
        4. Do not reproduce broken words or incomplete sentence fragments.
        5. Organize answers using headings and bullet points when appropriate.
        6. Correct obvious formatting and spacing issues.
        7. Do not invent information that is not present in the context.
        8. If information is incomplete, acknowledge that limitation.
        9. Focus on directly answering the user's question.
      `,

      prompt: `
        CONTEXT:

        ${context}

        USER QUESTION:

        ${userQuery}

        Provide a clear answer based on the context.
      `,
      onError({ error }) {
        console.error("Gemini streaming error:", error);
      }
    });

    console.log(result, 'gemini result');

         //  Set headers for raw chunked text streaming
  res.setHeader("Content-Type", "text/plain; charset=utf-8");
  res.setHeader("Transfer-Encoding", "chunked");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no"); // Prevents Nginx/proxy buffering
  res.flushHeaders();  

    // STEP 6: Stream generated text to Angular UI
    for await (const textPart of result.textStream) {

      if (res.destroyed) {
        break;
      }

      res.write(textPart);
    }

    // STEP 6: Return Gemini response
    // return res.json({
    //   success: true,
    //   question: userQuery,
    //   answer: result.text,
    //   sources: relevantDocs
    // });

     // STEP 7: Finish response   Close the HTTP response cleanly
    if (!res.destroyed) {
      res.end();
    }

    console.log("Gemini streaming completed!");

  
    
  } catch (error) {
    console.error("RAG Error:", error);
    //  return res.status(500).json({
    //   success: false,
    //   error: "Failed to process your question"
    // });

    if (!res.headersSent) {
      return res.status(500).json({
        success: false,
        error: error.message
      });
    }

    if (!res.destroyed) {
      res.end();
    }
    
  }
  
 

 
  
});

// 2. Function to retrieve laser welding data
async function getLaserData() {
  const laserdb = mongoose.connection.db;

  const laserCollection = laserdb.collection("laserData");

  const data = await laserCollection.find({}).toArray();

  return data;
}

async function verifyVectorIndexes() {
  const laserCollection =
  mongoose.connection.db.collection("laserData");

const indexes = await laserCollection.listSearchIndexes().toArray();

console.log(indexes);
  
}

// 4. Start application after database connection
async function startServer() {
  await connectDB();

  await createVectorIndex();

  await verifyVectorIndexes();

 server.listen(
    port, ()=> {
        console.log( 'listening to port 9000- rag1 project1');
    }
);
}

async function processTextData( laserDataText) {
 const dataChunks =  await createOverlappingChunks( laserDataText);
  await vectoriseChunks( dataChunks);

}

// async function vectoriseChunks( dataChunks) {

//   try {

//      // 3. Vectorize and prepare MongoDB documents
//     const laserChunkDocuments = [];
//     for (let i = 0; i < dataChunks.length; i++) {
//       const embedding = await getEmbedding(dataChunks[i]);
//       laserChunkDocuments.push({
//         weldingDataChunk: dataChunks[i],        
//         dataChunkIndex: i + 1,        
//         embedding,        
//       });
//     }

//     console.log('laserChunks : ' , laserChunkDocuments)
//     const laserCollection =
//     mongoose.connection.db.collection("laserData");

//     await laserCollection.insertMany(laserChunkDocuments);
    
//   } catch (error) {
//     console.log( 'error in vectorising')
    
//   }

// }


async function vectoriseChunks(dataChunks) {
  try {
    console.log("Total chunks:", dataChunks.length);

    const laserChunkDocuments = [];

    for (let i = 0; i < dataChunks.length; i++) {

      console.log(`Processing chunk ${i + 1}`);

      const embedding = await getEmbedding(dataChunks[i]);

      if (embedding.length !== 1536) {
        throw new Error(
          `Expected 1536 dimensions, got ${embedding.length}`
        );
      }

      laserChunkDocuments.push({
        weldingDataChunk: dataChunks[i],
        dataChunkIndex: i + 1,
        embedding
      });
    }

    console.log("All embeddings generated.");

    const laserCollection =
      mongoose.connection.db.collection("laserData");

    console.log("Inserting documents into MongoDB...");

    const result = await laserCollection.insertMany(
      laserChunkDocuments
    );

    console.log("Inserted:", result.insertedCount);

  } catch (error) {
    console.error("VECTORISATION ERROR:", error);
    throw error;
  }
}



// Helper: Split multi-line text into overlapping chunks
async function createOverlappingChunks(text, chunkSize = 500, overlap = 100) {
  // Clean up weird line breaks and extra spaces
        // const cleanText = text.replace(/\s+/g, ' ').trim();
  // Clean original text
  const cleanText = text
    .replace(/\r\n/g, "\n")
    .replace(/\s+/g, " ")
    .trim();

  const laserDataChunks = [];
  
  let startIndex = 0;
  while (startIndex < cleanText.length) {
    const endIndex = startIndex + chunkSize;
    laserDataChunks.push(cleanText.slice(startIndex, endIndex));
    // Move forward by (chunkSize - overlap) so chunks share context
    startIndex += (chunkSize - overlap);
  }
  
  return laserDataChunks;
}


// async function getEmbedding(text) {

//   const result = await embed({
//     model: google.embedding("gemini-embedding-001"),
//     value: text
//   });

//   return result.embedding;
// }


async function getEmbedding(text) {
  try {
    console.log("Calling Gemini embedding API...");

    const result = await embed({
      model: google.embedding("gemini-embedding-001"),
      value: text,
      providerOptions: {
        google: {
          taskType: "RETRIEVAL_DOCUMENT",
          outputDimensionality: 1536
        }
      }
    });

    console.log("Embedding generated!");
    console.log("Vector dimensions:", result.embedding.length);

    return result.embedding;

  } catch (error) {
    console.error("GEMINI ERROR:", error);
    throw error;
  }
}

startServer();


