# ABOUT

This is a silo for me to put up work I've tinkered with for one reason or another.
Generally, it's to cement idea's in my head whenever I'm presented with a complex
problem and find my brain going a bit mushy, even if they are concepts I've delt
with and learned in the past. Perhaps, especially in that case. 

Each item here is dont by me, with AI assistance generating Adversarial tests
for the work. It does me no good if I think something is great, only to have done
and learned things wrong. 

People care, so I'm stating.

## CONTENTS

- circular_buffer.hpp
    - A multi-producer single-consumer (MPSC) circular buffer implementation. Combined with
      memory_abstraction.hpp this can be either thread-safe or multi-process safe. But
      it's up to the user not to change roles for the wrapper. AKA once a consumer is 
      established, you can't simply change a producer to a consumer and expect things
      to work. See literaly the first 5 words of this paragraph.
- memory_abstraction.hpp
    - A think memory abstraction layer meant to allow pointer-like access to the data
      underneath. Currently there is a dynamic memory layer, but that will be joined by
      a shared memory layer soon to facilitate multi-process memory access.
