import time
import base64
import ujson
 

import numpy as np
import cv2 as cv

from pyflink.datastream.functions import MapFunction, ReduceFunction, FilterFunction
from llm_call import prompt_llm

### MAP FUNCTIONS ######

class MapDecodeStream(MapFunction):
    
    def map(self, encoded_data):

        decoded_data = ujson.loads(encoded_data)
        
        # Decode the image  
        decoded_image = base64.b64decode(decoded_data["frame"])
        np_data = np.fromstring(decoded_image,np.uint8)
        image = cv.imdecode(np_data, cv.IMREAD_UNCHANGED)

        # Both prompts travel with every frame; each pipeline picks its own.
        # The plain "prompt" key is what messages carried before the split, so
        # it is used as a fallback -- a job restarted against a topic that
        # still holds pre-split messages degrades to the old shared wording
        # instead of dying on a KeyError inside a Flink operator.
        legacy_prompt = decoded_data.get("prompt", "")

        return {
            "image" : image,
            "frame_id": decoded_data["frame_id"],
            "sent" : decoded_data["sent"],
            "in" : time.time(),
            "prompt-naive" : decoded_data.get("prompt-naive", legacy_prompt),
            "prompt-opt" : decoded_data.get("prompt-opt", legacy_prompt),
            "query": decoded_data["query"]
        }

class MapLLMSkip(MapFunction):
   
    def __init__(self, skip_amount, llm, llm_base_url):
        self.skip_amount = skip_amount #Number of frames to skip
        self.llm = llm
        self.llm_base_url = llm_base_url
        self.skip_countdown = -1 

    def map(self, data):

        answer = ""
        llm = ""

        start = time.time()
        """
        Test: We start by skipping after a single *successful* extraction has been made. Since the code is shared
        among different queries (i.e., prompts), we need to be generic enough in the prompt. We define what a *successful*
        extraction is in the prompt. For example, if the query asks for the car number, a successful extraction is one where
        the number is fully visible and returned by the LLM. Of course, this depends on the LLM itself...
        """
        if self.skip_countdown > 0:
            answer = "SKIPPED"
            llm = "NO CALL"
            self.skip_countdown -= 1
            data["llm_called"] = False

        else:
            if self.llm== "Test":
                choices = ("RED", "BLACK", "SKIP")
                answer = choices[np.random.randint(len(choices), size=1)[0]]
                llm = "test"
                time.sleep(0.1)        
            
            llm = self.llm
            answer = prompt_llm(llm, data["image"], data["prompt-opt"], self.llm_base_url)
            # data["llm_called"] = True

        end = time.time()
      
        data["llm_time"] = end-start
        data["llm"] = llm
        data["error"] = False #Check if answer was invalid
        data["error_reason"] = "" #Why answer was invalid
        data["car_presence"] = "" #Is there a car in the image?
        data["answer"] = answer

        split_answer = answer.upper().split()
        if len(split_answer) == 1:
            if split_answer[0] == "SKIP":
                data["car_presence"] = "SKIPPED"
                self.skip_countdown = self.skip_amount 
                #data["image"] = ""

            elif split_answer[0] == "SKIPPED": 
                data["car_presence"] = "NO"
                #data["image"] = ""

            else: 
                if data["query"] == "red-detect":
                    if split_answer[0] == "COLOR":
                        data["answer"] = "car is not red"
                    else:
                        data["answer"] = "red"

                elif data["query"] == "color-detect": 
                    split_detect = split_answer[0].split(";")
                    result = []
                    for string in split_detect:
                        if string == "COLOR":
                            result.append("color not recognized")
                        else:
                            result.append(string)
                    data["answer"] = "; ".join(result)
                

                elif data["query"] == "num2-detect":
                    if split_answer[0] == "NUMBER":
                        data["answer"] = "not car number 2"
                    else:
                        data["answer"] = "2" 

                elif data["query"] == "num-detect":
                    split_detect = split_answer[0].split(";")
                    result = []
                    for string in split_detect:
                        if string == "NUMBER":
                            result.append("number not recognized")
                        else:
                            result.append(string)
                    data["answer"] = "; ".join(result)

                data["car_presence"] = "YES" 
                self.skip_countdown = self.skip_amount


        else: 
            self.skip_countdown = self.skip_amount
            data["error"] = True
            data["error_reason"] = "LLM answer is longer than 1 word (this could happen in the manual query generation)"
        return data
    
class MapLLM(MapFunction):
   
    def __init__(self, skip_amount, llm, llm_base_url):
        self.llm = llm
        self.llm_base_url = llm_base_url

    def map(self, data):

        answer = ""
        llm = ""

        start = time.time()

        llm = self.llm
        answer = prompt_llm(llm, data["image"], data["prompt-naive"], self.llm_base_url)

        end = time.time()

        data["llm_time"] = end-start
        data["llm"] = llm
        data["error"] = False #Check if answer was invalid
        data["error_reason"] = "" #Why answer was invalid
        data["car_presence"] = "" #Is there a car in the image?
        data["answer"] = answer

        split_answer = answer.upper().split()
        if len(split_answer) == 1:
            # "empty" is this pipeline's no-car answer, deliberately not "skip".
            # The frame is kept: the naive pipeline ran the LLM on it, so it has
            # a result to show, and blanking it here is what made the naive
            # video drop frames it had actually processed.
            if split_answer[0] == "EMPTY":
                data["car_presence"] = "NO"
                data["answer"] = "no car detected"

            # Only reachable from a pre-split message or a manual query whose
            # generated prompt still says 'skip'. Kept so that case degrades to
            # the old behaviour rather than falling through to the query
            # parsers below, which would report "SKIP" as a detected colour.
            elif split_answer[0] == "SKIP":
                data["car_presence"] = "NO"
                data["image"] = ""

            else:
                if data["query"] == "red-detect":
                    if split_answer[0] == "COLOR":
                        data["answer"] = "car is not red"
                    else:
                        data["answer"] = "red"

                elif data["query"] == "color-detect": #check the prompt to see the structure of the possible answers and why we parse like this
                    split_detect = split_answer[0].split(";")
                    result = []
                    for string in split_detect:
                        if string == "COLOR":
                            result.append("color not recognized")
                        else:
                            result.append(string)
                    data["answer"] = "; ".join(result)
                

                elif data["query"] == "num2-detect":
                    if split_answer[0] == "NUMBER":
                        data["answer"] = "not car number 2"
                    else:
                        data["answer"] = "2" 

                elif data["query"] == "num-detect":
                    split_detect = split_answer[0].split(";")
                    result = []
                    for string in split_detect:
                        if string == "NUMBER":
                            result.append("number not recognized")
                        else:
                            result.append(string)
                    data["answer"] = "; ".join(result)

                data["car_presence"] = "YES" 

        else: #any other case is an error
            data["error"] = True
            data["error_reason"] = "LLM answer is longer than 1 word (this could happen in the manual query generation)"
        # data["answer"] = "I am testing naive"
        return data


class MapResizeImage(MapFunction):
    def __init__(self, width, height):
        self.width = width
        self.height = height
    def map(self, data):
        #YOLO needs 640x640 
        data["image"] = cv.resize(data["image"], (self.width, self.height), interpolation=cv.INTER_AREA)         
        return data
    
class MapRecolorImage(MapFunction):
    
    def map(self, data):
        data["image"] = cv.cvtColor(data["image"], cv.COLOR_BGR2GRAY)

        return data  

class MapCropImage(MapFunction):

    def __init__(self, x_start, x_end, y_start, y_end):
        #Box coordinates used for cropping (region specified by them) 
        self.x_start = x_start
        self.y_start = y_start
        self.x_end = x_end
        self.y_end = y_end

    def map(self, data):

        data["image"] = data["image"][self.y_start:self.y_end, self.x_start:self.x_end] 

        return data

class MapChangeFormat(MapFunction):
    def map(self, data):
        return {
            "result" : [data["result"]],
            "in_first" : data["in"],
            "in_last" : data["in"],
            "llm_time" : [data["llm_time"]],
            "llm" : data["llm"],
            "frames" : 1
        }

class MapAddMetrics(MapFunction):

    def __init__(self, query_title):
        super().__init__()

        self.query_title = query_title

    def map(self, data):

        result = {}
        result["Frame id"]=data["frame_id"]
        result["Query"] = data["query"]
        result["LLM"] = data["llm"] 

        result["Answer"] = data["answer"]
        result["Error"] = data["error"]
        result["Error_reason"] = data["error_reason"]


        result["Sent"] = data["sent"]
        result["Frame Latency"] = time.time() - data["in"]
        result["LLM Latency"] = data["llm_time"]
        result["llm_called"] = data.get("llm_called", True)

        # The prompt is deliberately not echoed back. It was 623 of the 877
        # bytes in every result message and nothing reads it -- not
        # video_receiver.py, not the frontend -- so it was pure weight on a
        # topic the presenter laptop pulls across the network. Two prompts
        # would have made it worse.
        if isinstance(data["image"], np.ndarray):
            _, compressed = cv.imencode('.jpg', data["image"])
            result["image"] = base64.b64encode(compressed).decode()
        else:
            result["image"] = ""
        return result 
   
###############

### REDUCE FUNCTIONS ######

class ReduceWindowResults(ReduceFunction):

    def reduce(self, value1, value2):
        return {
            "result" : [*value1["result"], *value2["result"]],
            "annotation" : [*value1["annotation"], *value2["annotation"]],
            "in_first" : min(value1["in_first"], value2["in_first"]),
            "in_last" : max(value1["in_last"], value2["in_last"]),
            "llm_time" : [*value1["llm_time"], *value2["llm_time"]],
            "llm" : value1["llm"],
            "frames" : value1["frames"] + value2["frames"]
        }

###############

### FILTER FUNCTIONS ######

class ColorFilter(FilterFunction):

    def __init__(self, color):
        self.color = color

    def filter(self, data):
        return data["car_color"] == self.color #FilterFunction works with predicates. Return True for values that should be retained 


###############

